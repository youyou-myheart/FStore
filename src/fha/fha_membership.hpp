#pragma once

#include "fha/fha_storage.hpp"

#include <array>
#include <string>
#include <string_view>

namespace chunkstore::fha {
// Immutable, externally allocated destination. Positions refer to the OLD
// root's replica ordering. Removed/lost voters still receive every write, but
// their acknowledgements cannot complete the transfer.
void validate_members(const std::array<std::string, 5>& members);
struct MembershipChange {
    std::string change_id;
    std::uint64_t epoch = 0;
    std::string old_root, new_root, manifest_id;
    std::array<std::string, 5> old_members, new_members;
    unsigned excluded = 0;
    unsigned eligible() const;
    void validate() const;
    bool operator==(const MembershipChange&) const = default;
};

std::string encode_membership(const MembershipChange& change);
MembershipChange decode_membership(std::string_view bytes);
bool is_membership(std::string_view bytes);
} // namespace chunkstore::fha
