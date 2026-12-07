#pragma once
#include "fha/fha_storage.hpp"
#include "support/unit.hpp"

namespace paused_test {
using namespace chunkstore::fha;
using unit::check;
struct Peer : Replica {
    FileReplica disk;
    bool paused = false;
    struct Call final : PendingWrite {
        Peer& peer; CompletionSignal& signal;
        std::string id, data; std::uint64_t offset; bool seal;
        bool done = false, failed = false;
        const std::thread::id owner = std::this_thread::get_id();
        Call(Peer& p, CompletionSignal& s, std::string i, std::uint64_t o, std::string bytes, bool close)
            : peer(p), signal(s), id(std::move(i)), data(std::move(bytes)), offset(o), seal(close) { peer.pending = this; }
        ~Call() { if (owner != std::this_thread::get_id()) std::terminate(); if (peer.pending == this) peer.pending = nullptr; }
        bool ready() const override { return done; }
        void finish() override { check(done, "finished before completion"); if (failed) throw Unavailable("replica failed"); }
        void release(bool fail) {
            failed = fail;
            if (!fail) peer.disk.write(id, offset, data, seal);
            done = true; signal.notify();
        }
    };
    Call* pending = nullptr;
    explicit Peer(const std::filesystem::path& path) : disk(path) {}
    void create(const std::string& id, std::uint64_t capacity) override { disk.create(id, capacity); }
    View read(const std::string& id) override { return disk.read(id); }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override { disk.write(id, offset, data, seal); }
    std::unique_ptr<PendingWrite> begin_write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal, CompletionSignal& signal) override {
        if (!paused) return Replica::begin_write(id, offset, data, seal, signal);
        check(!pending, "replica issued overlapping conditional writes");
        return std::make_unique<Call>(*this, signal, id, offset, std::string(data), seal);
    }
};
}
