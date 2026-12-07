#include "fha/fha_manifest.hpp"
#include <limits>

namespace chunkstore::fha {
namespace {
void put(std::string& out, std::uint64_t n, unsigned width) {
    for (unsigned i = width; i; --i) out.push_back(static_cast<char>(n >> ((i - 1) * 8)));
}
std::uint64_t take(std::string_view& in, unsigned width) {
    if (in.size() < width) throw Corrupt("short Manifest control integer");
    std::uint64_t n = 0;
    for (unsigned i = 0; i < width; ++i) n = (n << 8) | static_cast<unsigned char>(in[i]);
    in.remove_prefix(width); return n;
}
void bytes(std::string& out, std::string_view in) { put(out, in.size(), 4); out.append(in); }
std::string take_bytes(std::string_view& in) {
    const auto n = take(in, 4);
    if (n > in.size()) throw Corrupt("short Manifest control string");
    std::string result(in.substr(0, n)); in.remove_prefix(n); return result;
}
void validate(const ControlCommand& c) {
    if (c.id.empty() || c.id.size() > 256 || c.target.size() > 128 || c.payload.size() > max_chunk_bytes - 1024)
        throw std::invalid_argument("invalid Manifest control bounds");
    switch (c.type) {
    case ControlType::Checkpoint:
        if (!c.at_lsn || !c.target.empty() || !c.payload.empty()) throw std::invalid_argument("checkpoint requires an exact LSN");
        break;
    case ControlType::StepDown:
        if (c.at_lsn || !c.target.empty() || !c.payload.empty()) throw std::invalid_argument("invalid immediate step-down");
        break;
    case ControlType::TransferLeader:
        if (c.at_lsn || c.target.empty() || !c.payload.empty()) throw std::invalid_argument("transfer requires a target without an apply LSN");
        break;
    case ControlType::ChangeMember:
        if (c.at_lsn || !c.target.empty() || c.payload.empty()) throw std::invalid_argument("invalid membership control");
        (void)decode_membership(c.payload); break;
    default: throw std::invalid_argument("unknown Manifest control type");
    }
}
}
std::string encode_control(const ControlCommand& c) {
    validate(c); std::string result("FCC1"); put(result, static_cast<unsigned>(c.type), 1);
    put(result, c.at_lsn.has_value(), 1); if (c.at_lsn) put(result, *c.at_lsn, 8);
    bytes(result, c.id); bytes(result, c.target); bytes(result, c.payload); return result;
}
ControlCommand decode_control(std::string_view in) {
    if (!in.starts_with("FCC1")) throw Corrupt("invalid Manifest control version");
    in.remove_prefix(4); ControlCommand c; c.type = static_cast<ControlType>(take(in, 1));
    const auto present = take(in, 1); if (present > 1) throw Corrupt("invalid control LSN presence");
    if (present) c.at_lsn = take(in, 8);
    c.id = take_bytes(in); c.target = take_bytes(in); c.payload = take_bytes(in);
    if (!in.empty()) throw Corrupt("trailing Manifest control data");
    try { validate(c); } catch (const std::invalid_argument& e) { throw Corrupt(e.what()); }
    return c;
}
}
