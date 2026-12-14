#include "common/metaspace.hpp"
#include "fha/fha_membership.hpp"

#include <algorithm>
#include <bit>
#include <set>

namespace chunkstore::fha {
namespace {
constexpr std::string_view magic("\0FHC1", 5);
void put(std::string& out, std::uint64_t n, unsigned size) {
    for (unsigned i = size; i; --i) out.push_back(static_cast<char>(n >> (8 * (i - 1))));
}
std::uint64_t get(std::string_view& in, unsigned size) {
    if (in.size() < size) throw Corrupt("truncated membership record");
    std::uint64_t n = 0;
    for (unsigned i = 0; i < size; ++i) n = (n << 8) | static_cast<unsigned char>(in[i]);
    in.remove_prefix(size); return n;
}
void put_string(std::string& out, std::string_view value) { put(out, value.size(), 2); out += value; }
std::string get_string(std::string_view& in) {
    const auto size = get(in, 2);
    if (size > in.size()) throw Corrupt("truncated membership string");
    std::string result(in.substr(0, size)); in.remove_prefix(size); return result;
}
bool id(std::string_view value) {
    return !value.empty() && value.size() <= 128 && value != "." && value != ".." &&
        value.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") == value.npos;
}
}
unsigned MembershipChange::eligible() const {
    unsigned mask = 0;
    for (unsigned i = 0; i < 5; ++i) {
        if (!(excluded & (1u << i)) && std::find(new_members.begin(), new_members.end(), old_members[i]) != new_members.end()) mask |= 1u << i;
    }
    return mask;
}
void validate_members(const std::array<std::string, 5>& members) {
    std::set<std::string> distinct;
    for (const auto& member : members) {
        if (member.empty() || member.size() > 256 || member.find_first_of("\r\n\t ") != member.npos || member.find('\0') != member.npos) {
            throw std::invalid_argument("invalid membership endpoint");
        }
        distinct.insert(member);
    }
    if (distinct.size() != 5) throw std::invalid_argument("membership requires five distinct endpoints");
}
void MembershipChange::validate() const {
    if (!epoch || !id(change_id) || !metaspace::is_root(old_root) || !metaspace::is_root(new_root) ||
        old_root == new_root || !metaspace::is_manifest(manifest_id) ||
        old_root.compare(0, 5, new_root, 0, 5) || old_root.compare(0, 5, manifest_id, 0, 5) || (excluded & ~31u)) {
        throw std::invalid_argument("invalid membership identity, epoch or exclusion mask");
    }
    validate_members(old_members);
    validate_members(new_members);
    if (std::popcount(eligible()) < 3) throw std::invalid_argument("membership change requires three retained eligible voters");
}
bool is_membership(std::string_view bytes) { return bytes.starts_with(magic); }
std::string encode_membership(const MembershipChange& change) {
    change.validate();
    std::string out(magic); put(out, change.epoch, 8); put(out, change.excluded, 1);
    for (const auto* value : {&change.change_id, &change.old_root, &change.new_root, &change.manifest_id}) put_string(out, *value);
    for (const auto* members : {&change.old_members, &change.new_members}) for (const auto& member : *members) put_string(out, member);
    return out;
}
MembershipChange decode_membership(std::string_view bytes) {
    if (!is_membership(bytes)) throw Corrupt("invalid membership record magic");
    bytes.remove_prefix(magic.size());
    MembershipChange result;
    result.epoch = get(bytes, 8); result.excluded = static_cast<unsigned>(get(bytes, 1));
    for (auto* value : {&result.change_id, &result.old_root, &result.new_root, &result.manifest_id}) *value = get_string(bytes);
    for (auto* members : {&result.old_members, &result.new_members}) for (auto& member : *members) member = get_string(bytes);
    if (!bytes.empty()) throw Corrupt("trailing membership record bytes");
    try { result.validate(); } catch (const std::invalid_argument& error) { throw Corrupt(error.what()); }
    return result;
}
} // namespace chunkstore::fha
