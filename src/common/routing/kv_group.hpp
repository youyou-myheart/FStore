#pragma once
#include <stdexcept>
#include <string>
#include <string_view>

namespace chunkstore::meta {
// Separate from the legacy arbitrary-byte user namespace. Hex encoding is
// injective, bounded and cannot swallow the '/' terminator or another group.
inline std::string group_suffix(std::string_view route) {
    if (route.size() > 1024) throw std::invalid_argument("route_key exceeds 1024 bytes");
    static constexpr char digits[] = "0123456789abcdef";
    std::string value; value.reserve(route.size() * 2 + 1);
    for (unsigned char byte : route) { value += digits[byte >> 4]; value += digits[byte & 15]; }
    value += '/'; return value;
}
}
