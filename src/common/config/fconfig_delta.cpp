#include "common/config/fconfig_delta.hpp"
#include <butil/crc32c.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/unknown_field_set.h>
#include <limits>
#include <stdexcept>

namespace chunkstore::config_sync {
namespace {
using Message = google::protobuf::Message;
using Field = google::protobuf::FieldDescriptor;
constexpr std::size_t max_bytes = 16 * 1024 * 1024;
constexpr unsigned max_depth = 32;
std::uint32_t checksum(std::string_view bytes) { return butil::crc32c::Value(bytes.data(), bytes.size()); }
void require(bool value, const char* error) { if (!value) throw std::invalid_argument(error); }

void copy_field(const Message& source, Message& target, const Field* field) {
    const auto* from = source.GetReflection(); const auto* to = target.GetReflection();
    to->ClearField(&target, field);
    const bool repeated = field->is_repeated();
    const int size = repeated ? from->FieldSize(source, field) : (from->HasField(source, field) ? 1 : 0);
    for (int i = 0; i < size; ++i) {
        switch (field->cpp_type()) {
#define COPY(Type, Method) \
        case Field::CPPTYPE_##Type: \
            if (repeated) to->Add##Method(&target, field, from->GetRepeated##Method(source, field, i)); \
            else to->Set##Method(&target, field, from->Get##Method(source, field)); \
            break;
        COPY(INT32, Int32) COPY(INT64, Int64) COPY(UINT32, UInt32) COPY(UINT64, UInt64)
        COPY(DOUBLE, Double) COPY(FLOAT, Float) COPY(BOOL, Bool) COPY(ENUM, EnumValue) COPY(STRING, String)
#undef COPY
        case Field::CPPTYPE_MESSAGE:
            if (repeated) to->AddMessage(&target, field)->CopyFrom(from->GetRepeatedMessage(source, field, i));
            else to->MutableMessage(&target, field)->CopyFrom(from->GetMessage(source, field));
            break;
        }
    }
}
std::string field_bytes(const Message& source, const Field* field) {
    std::unique_ptr<Message> value(source.New()); copy_field(source, *value, field); return value->SerializeAsString();
}
void diff(const Message& before, const Message& after, wire::MessagePatch& patch, unsigned depth) {
    if (before.SerializeAsString() == after.SerializeAsString()) return;
    require(depth <= max_depth, "configuration patch nesting too deep");
    const auto* a = before.GetReflection(); const auto* b = after.GetReflection();
    // New schemas can always exchange full snapshots without losing unknowns.
    require(a->GetUnknownFields(before).empty() && b->GetUnknownFields(after).empty(), "unknown configuration fields require full snapshot");
    const auto* descriptor = after.GetDescriptor();
    for (int i = 0; i < descriptor->field_count(); ++i) {
        const auto* field = descriptor->field(i);
        if (field->cpp_type() != Field::CPPTYPE_MESSAGE || field->is_map() ||
            (!field->is_repeated() && a->HasField(before, field) != b->HasField(after, field))) {
            auto bytes = field_bytes(after, field);
            if (bytes == field_bytes(before, field)) continue;
            auto* change = patch.add_fields(); change->set_number(field->number()); change->set_replace(true);
            change->set_replacement(std::move(bytes)); continue;
        }
        wire::FieldPatch change; change.set_number(field->number());
        const int old_size = field->is_repeated() ? a->FieldSize(before, field) : (a->HasField(before, field) ? 1 : 0);
        const int new_size = field->is_repeated() ? b->FieldSize(after, field) : (b->HasField(after, field) ? 1 : 0);
        if (old_size != new_size) change.set_size(new_size);
        for (int j = 0; j < new_size; ++j) {
            const auto& current = field->is_repeated() ? b->GetRepeatedMessage(after, field, j) : b->GetMessage(after, field);
            std::unique_ptr<Message> empty;
            if (j >= old_size) empty.reset(current.New());
            const auto& previous = empty ? *empty : field->is_repeated() ? a->GetRepeatedMessage(before, field, j) : a->GetMessage(before, field);
            wire::ElementPatch element; element.set_index(j);
            diff(previous, current, *element.mutable_patch(), depth + 1);
            if (empty || !element.patch().fields().empty()) *change.add_elements() = std::move(element);
        }
        if (change.has_size() || !change.elements().empty()) *patch.add_fields() = std::move(change);
    }
}
void patch_message(Message& target, const wire::MessagePatch& patch, unsigned depth) {
    require(depth <= max_depth && patch.GetReflection()->GetUnknownFields(patch).empty(), "unsupported configuration patch");
    const auto* reflection = target.GetReflection();
    std::uint32_t previous_field = 0;
    for (const auto& change : patch.fields()) {
        require(change.number() > previous_field && change.number() <= INT32_MAX, "duplicate or unordered patch fields");
        previous_field = change.number();
        const auto* field = target.GetDescriptor()->FindFieldByNumber(change.number());
        require(field && change.GetReflection()->GetUnknownFields(change).empty(), "unknown patch field");
        if (change.replace()) {
            require(!change.has_size() && change.elements().empty(), "conflicting field patch modes");
            std::unique_ptr<Message> parsed(target.New());
            require(parsed->ParseFromString(change.replacement()), "invalid field replacement encoding");
            const auto* r = parsed->GetReflection(); std::vector<const Field*> present; r->ListFields(*parsed, &present);
            require(r->GetUnknownFields(*parsed).empty() && (present.empty() || (present.size() == 1 && present[0] == field)), "replacement touches other fields");
            copy_field(*parsed, target, field); continue;
        }
        require(change.replacement().empty() && field->cpp_type() == Field::CPPTYPE_MESSAGE && !field->is_map(), "invalid recursive field patch");
        const int old_size = field->is_repeated() ? reflection->FieldSize(target, field) : (reflection->HasField(target, field) ? 1 : 0);
        const auto count = change.has_size() ? change.size() : static_cast<std::uint32_t>(old_size);
        require(!change.has_size() || field->is_repeated(), "size on singular patch field");
        require(count <= INT32_MAX && count <= static_cast<std::uint64_t>(old_size) + change.elements_size(), "unbounded repeated field growth");
        if (field->is_repeated()) {
            while (reflection->FieldSize(target, field) > static_cast<int>(count)) reflection->RemoveLast(&target, field);
            while (reflection->FieldSize(target, field) < static_cast<int>(count)) reflection->AddMessage(&target, field);
        }
        std::optional<std::uint32_t> previous_index; std::uint32_t appended = 0;
        for (const auto& element : change.elements()) {
            require(element.index() < count && (!previous_index || element.index() > *previous_index) && element.has_patch() &&
                    element.GetReflection()->GetUnknownFields(element).empty(), "invalid or duplicate element patch");
            previous_index = element.index(); if (element.index() >= static_cast<std::uint32_t>(old_size)) ++appended;
            auto* value = field->is_repeated() ? reflection->MutableRepeatedMessage(&target, field, element.index()) : reflection->MutableMessage(&target, field);
            patch_message(*value, element.patch(), depth + 1);
        }
        require(count <= static_cast<std::uint32_t>(old_size) || appended == count - old_size, "missing appended element patches");
    }
}
}
Image::Image(master::ConfigurationSnapshot value) : snapshot(std::move(value)), bytes(snapshot.SerializeAsString()), checksum(config_sync::checksum(bytes)) {
    require(bytes.size() <= max_bytes, "configuration exceeds sync limit");
}
History::History(std::size_t count, std::size_t bytes) : max_images_(count), max_bytes_(bytes) {
    require(count && bytes, "configuration history limits must be positive");
}
std::shared_ptr<const Image> History::remember(master::ConfigurationSnapshot value) {
    if (!images_.empty() && value.revision() == images_.back()->snapshot.revision()) {
        require(value.SerializeAsString() == images_.back()->bytes, "conflicting configuration at same revision");
        return images_.back();
    }
    require(images_.empty() || value.revision() > images_.back()->snapshot.revision(), "configuration revision regressed");
    auto image = std::make_shared<const Image>(std::move(value)); images_.push_back(image); bytes_ += image->bytes.size();
    while (images_.size() > 1 && (images_.size() > max_images_ || bytes_ > max_bytes_)) {
        bytes_ -= images_.front()->bytes.size(); images_.pop_front();
    }
    return image;
}
std::optional<wire::ConfigurationDelta> difference(const Image& base, const Image& target) {
    if (base.snapshot.revision() >= target.snapshot.revision() || base.snapshot.layout_identity() != target.snapshot.layout_identity() ||
        base.snapshot.topology().cluster_id() != target.snapshot.topology().cluster_id()) return std::nullopt;
    wire::ConfigurationDelta delta; delta.set_base_revision(base.snapshot.revision()); delta.set_revision(target.snapshot.revision());
    delta.set_base_checksum(base.checksum); delta.set_checksum(target.checksum);
    try { diff(base.snapshot, target.snapshot, *delta.mutable_patch(), 0); }
    catch (const std::invalid_argument&) { return std::nullopt; }
    return delta;
}
master::ConfigurationSnapshot apply(const Image& base, const wire::ConfigurationDelta& delta) {
    require(delta.ByteSizeLong() <= max_bytes && delta.has_patch() && delta.GetReflection()->GetUnknownFields(delta).empty(), "invalid configuration delta");
    require(base.snapshot.revision() == delta.base_revision() && base.checksum == delta.base_checksum() && delta.revision() > delta.base_revision(), "configuration delta base mismatch");
    auto result = base.snapshot; patch_message(result, delta.patch(), 0);
    require(result.ByteSizeLong() <= max_bytes && result.revision() == delta.revision() && checksum(result.SerializeAsString()) == delta.checksum(), "configuration delta result mismatch");
    require(result.layout_identity() == base.snapshot.layout_identity() && result.topology().cluster_id() == base.snapshot.topology().cluster_id(), "configuration identity changed");
    return result;
}
wire::PushConfigurationRequest prepare(const Image& target, const Image* base, bool supported, const master::ListResponse& observations) {
    wire::PushConfigurationRequest request; request.set_protocol_version(1);
    request.set_configuration_revision(target.snapshot.revision()); request.set_configuration_checksum(target.checksum);
    *request.mutable_observations()->mutable_servers() = observations.servers();
    if (supported && base && base->snapshot.revision() == target.snapshot.revision() && base->bytes == target.bytes) return request;
    if (supported && base) {
        auto delta = difference(*base, target);
        if (delta && delta->ByteSizeLong() < target.bytes.size()) { *request.mutable_delta() = std::move(*delta); return request; }
    }
    *request.mutable_snapshot() = target.snapshot;
    if (!supported) *request.mutable_observations()->mutable_topology() = target.snapshot.topology(); // Old FMeta compatibility.
    return request;
}
bool acknowledged(const Image& target, const wire::MetaStatus& response) {
    return response.has_status() && response.status().code() == master::OK && !response.need_snapshot() && response.supports_delta() &&
        response.configuration_revision() == target.snapshot.revision() && response.configuration_checksum() == target.checksum;
}
}
