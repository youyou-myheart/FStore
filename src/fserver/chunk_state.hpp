#pragma once
#include <filesystem>
#include "common/chunk_types.hpp"

namespace chunkstore {
inline constexpr char close_reason_attribute[] = "user.chunkstore.close_reason";
// Call only for a .frozen file. A persisted close reason is required.
State load_closed_state(int fd);
State load_closed_state(const std::filesystem::path& path);
void save_closed_state(int fd, State state);
}
