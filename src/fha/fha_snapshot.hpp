#pragma once
#include <functional>
#include <string_view>

namespace chunkstore::fha {
// Synchronous producer; mutable FSMs use their owner, immutable borrowed views
// may use the checkpoint worker. Views are borrowed for one sink call;
// a source must either emit the complete image or throw, never truncate it.
using SnapshotSink = std::function<void(std::string_view)>;
using SnapshotSource = std::function<void(const SnapshotSink&)>;
}
