#pragma once
#include "fha/fha_storage.hpp"
#include "support/unit.hpp"
#include <deque>
#include <algorithm>

namespace paused_test {
using namespace chunkstore::fha;
using unit::check;
struct Peer : Replica {
    FileReplica disk;
    bool paused = false, unavailable = false;
    struct Call final : PendingWrite {
        Peer& peer; CompletionSignal& signal;
        std::string id, data; std::uint64_t offset; bool seal;
        bool done = false, failed = false;
        const std::thread::id owner = std::this_thread::get_id();
        Call(Peer& p, CompletionSignal& s, std::string i, std::uint64_t o, std::string bytes, bool close)
            : peer(p), signal(s), id(std::move(i)), data(std::move(bytes)), offset(o), seal(close) { peer.calls.push_back(this); peer.pending = peer.calls.front(); }
        ~Call() { if (owner != std::this_thread::get_id()) std::terminate(); std::erase(peer.calls, this); peer.pending = peer.calls.empty() ? nullptr : peer.calls.front(); }
        bool ready() const override { return done; }
        void finish() override { check(done, "finished before completion"); if (failed) throw Unavailable("replica failed"); }
        void release(bool fail, bool notify = true) {
            failed = fail;
            if (!fail) peer.write(id, offset, data, seal);
            done = true; if (notify) signal.notify();
        }
    };
    std::map<std::string, unsigned> range_reads;
    Call* pending = nullptr;
    std::deque<Call*> calls;
    explicit Peer(const std::filesystem::path& path) : disk(path) {}
    void create(const std::string& id, std::uint64_t capacity) override { if (unavailable) throw Unavailable("offline"); disk.create(id, capacity); }
    View read(const std::string& id) override { if (unavailable) throw Unavailable("offline"); return disk.read(id); }
    RangeView read_range(const std::string& id, std::uint64_t offset, std::uint64_t length) override {
        ++range_reads[id]; return Replica::read_range(id, offset, length);
    }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override { if (unavailable) throw Unavailable("offline"); disk.write(id, offset, data, seal); }
    std::unique_ptr<PendingWrite> begin_append(const std::string& id, std::uint64_t offset, std::string_view data, CompletionSignal& signal) override {
        if (!paused) { write(id, offset, data, false); return {}; }
        return std::make_unique<Call>(*this, signal, id, offset, std::string(data), false);
    }
    std::unique_ptr<PendingWrite> begin_write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal, CompletionSignal& signal) override {
        if (!paused) return Replica::begin_write(id, offset, data, seal, signal);
        check(!pending, "replica issued overlapping conditional writes");
        return std::make_unique<Call>(*this, signal, id, offset, std::string(data), seal);
    }
};
}
