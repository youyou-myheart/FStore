#include "fha/fha_instance.hpp"
#include "kv/replicated_kv.hpp"
#include "support/lease_clock.hpp"
#include "support/unit.hpp"
#include "support/paused_replica.hpp"
#include <filesystem>
#include <unistd.h>

using namespace chunkstore;
using namespace chunkstore::fha;
using unit::check;
namespace {
struct Directory {
    std::filesystem::path path;
    Directory() { char p[] = "/tmp/fstore-fha-async-XXXXXX"; if (!mkdtemp(p)) throw std::runtime_error("mkdtemp"); path = p; }
    ~Directory() { std::error_code error; std::filesystem::remove_all(path, error); }
};
using paused_test::Peer;
void quorum_then_apply_on_owner_and_exclusive_mutations() {
    Directory directory; test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> replicas;
    for (unsigned i = 0; i < 5; ++i) replicas.push_back(std::make_shared<Peer>(directory.path / std::to_string(i)));
    auto peer = [&](unsigned i) -> Peer& { return static_cast<Peer&>(*replicas[i]); };
    Instance leader(replicas, "root", "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &clock);
    leader.bootstrap(); leader.campaign(); kv::DB db(leader);
    for (unsigned i = 0; i < 5; ++i) peer(i).paused = true;
    auto write = db.PutAsync(std::string("key"), std::string("value"));
    check(!write.ready() && leader.status().last_applied == 0 && !db.GetAsync("key").get(), "write applied before quorum");
    auto other = db.PutAsync("other", "queued");
    check(!other.ready(), "different-row write did not wait asynchronously for its submission turn");
    unit::expect<Conflict>([&] { leader.campaign(); });
    peer(0).pending->release(false); peer(1).pending->release(false); async::poll();
    check(!write.ready() && !leader.get_async("key").get(), "minority write became visible");
    peer(2).pending->release(false);
    check(write.get() == 1 && db.GetAsync("key").get() == "value", "quorum success did not apply before completion");
    peer(3).pending->release(false); peer(4).pending->release(false);
    async::poll();
    for (unsigned i = 0; i < 5; ++i) peer(i).pending->release(false);
    check(other.get() == 2 && leader.get("other") == "queued", "queued proposal lost LSN order");
    auto failed = db.PutAsync("failed", "not-committed");
    auto same_failed = db.PutAsync("failed", "queued");
    auto other_failed = db.PutAsync("elsewhere", "queued");
    peer(0).pending->release(false); peer(1).pending->release(false);
    for (unsigned i = 2; i < 5; ++i) peer(i).pending->release(true);
    unit::expect<Unavailable>([&] { failed.get(); });
    unit::expect<Conflict>([&] { same_failed.get(); });
    unit::expect<Conflict>([&] { other_failed.get(); });
    check(!leader.status().leader && leader.status().last_applied == 2 && !leader.get_async("failed").get(), "failed quorum applied or retained primary");
    check(leader.scan_async("", std::nullopt, 10).get().entries.size() == 2, "async scan lost committed FSM");
    for (unsigned i = 0; i < 5; ++i) peer(i).paused = false;
    leader.campaign();
    check(db.PutAsync("failed", "recovered").get() >= 3 && leader.get("failed") == "recovered",
          "failed proposal left row/submission lock held after campaign");
}

void queued_batch_owns_input_and_releases_on_encoding_error() {
    Directory directory; test::LeaseClock clock;
    std::vector<std::shared_ptr<Replica>> replicas;
    for (unsigned i = 0; i < 5; ++i) replicas.push_back(std::make_shared<Peer>(directory.path / std::to_string(i)));
    Instance leader(replicas, "root", "leader", max_chunk_bytes, std::make_unique<KvFsm>(), &clock);
    leader.bootstrap(); leader.campaign(); kv::DB db(leader);
    for (auto& p : replicas) static_cast<Peer&>(*p).paused = true;
    auto first = db.PutAsync("a", "first");
    kv::WriteBatch batch; batch.Put("b", "second"); batch.Put("a", "second");
    auto second = db.WriteAsync(batch);
    batch.Clear(); batch.Put("a", "wrong"); // Caller may reuse or destroy it immediately.
    auto removed = db.DeleteAsync("a");
    kv::WriteBatch bad; bad.Put("a", "placeholder");
    auto failed = db.WriteStampedAsync(bad, "a", [](std::uint64_t) -> std::string { throw std::invalid_argument("encoder failure"); });
    auto last = db.PutAsync("a", "last");
    unsigned rounds = 0;
    while (!last.ready()) {
        check(++rounds < 30, "queued batch stalled");
        for (auto& p : replicas) { auto* call = static_cast<Peer&>(*p).pending; if (call && !call->done) call->release(false); }
        async::poll();
    }
    check(first.get() == 1 && second.get() == 2 && removed.get() == 3 && last.get() == 4, "same-row batches lost FIFO order");
    unit::expect<std::invalid_argument>([&] { failed.get(); });
    check(db.Get("a") == "last" && db.Get("b") == "second", "queued batch borrowed caller input or failed operation mutated FSM");
}
}
int main() { return unit::run({{"quorum_then_apply_on_owner_and_exclusive_mutations", quorum_then_apply_on_owner_and_exclusive_mutations},
    {"queued batch input, delete and encoding failure", queued_batch_owns_input_and_releases_on_encoding_error}}); }
