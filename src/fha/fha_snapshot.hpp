#pragma once
#include <functional>
#include <string_view>

namespace chunkstore::fha {
// Synchronous owner-thread producer. Views are borrowed for one sink call;
// a source must either emit the complete image or throw, never truncate it.
using SnapshotSink = std::function<void(std::string_view)>;
using SnapshotSource = std::function<void(const SnapshotSink&)>;
}
