#include "support/chunk_ids.hpp"
#include "support/lease_clock.hpp"
#include "fmeta/fmeta_shard.hpp"
#include "kv/replicated_kv.hpp"
#include "common/topology/fmaster_store.hpp"
#include "fha/fha_instance.hpp"
#include "support/fmaster_fixture.hpp"
#include "common/chunk_id.hpp"
#include "support/unit.hpp"

#include <algorithm>
#include <array>
#include <filesystem>
#include <set>
#include <unistd.h>

using namespace fmaster_test;
using unit::check;
namespace fha = chunkstore::fha;
namespace fs = std::filesystem;
namespace {
struct Directory {
    fs::path path;
    Directory() {
        char name[] = "/tmp/fmaster-blob-catalog-XXXXXX";
        if (!::mkdtemp(name)) throw std::runtime_error("mkdtemp");
        path = name;
    }
    ~Directory() { std::error_code ignored; fs::remove_all(path, ignored); }
};

class Voter final : public fha::Replica {
public:
    explicit Voter(const fs::path& path) : file_(path) {}
    bool online = true, lose_log_reply = false;
    void create(const std::string& id, std::uint64_t capacity) override { available(); file_.create(id, capacity); }
    fha::View read(const std::string& id) override { available(); return file_.read(id); }
    fha::Head head(const std::string& id) override { available(); return file_.head(id); }
    void write(const std::string& id, std::uint64_t offset, std::string_view data, bool seal) override {
        available(); file_.write(id, offset, data, seal);
        if (lose_log_reply && !seal && test::journal_data(id)) throw fha::Unavailable("durable log acknowledgement lost");
    }
private:
    fha::FileReplica file_;
    void available() const { if (!online) throw fha::Unavailable("metadata voter offline"); }
};

wire::Space configure(master::Store& store, bool other_first = false, std::uint64_t chunk_size = 65536) {
    for (unsigned i = 1; i <= 3; ++i) node(store, i, "a");
    wire::SpaceResponse result;
    if (other_first) store.create_space(creation("other", wire::PlacementPolicy::SINGLE_DATACENTER), result);
    auto request = creation("logs", wire::PlacementPolicy::SINGLE_DATACENTER);
    request.mutable_spec()->set_chunk_size(chunk_size);
    store.create_space(request, result);
    store.enable_fha_blob_catalog();
    return result.space();
}

struct Fixture {
    test::LeaseClock clock;
    Directory directory;
    master::Store store;
    wire::Space space;
    std::array<std::shared_ptr<Voter>, 5> voters;
    std::vector<std::shared_ptr<fha::Replica>> replicas;
    std::unique_ptr<fha::Instance> primary;
    std::unique_ptr<chunkstore::kv::DB> db;
    std::unique_ptr<chunkstore::meta::Shard> catalog;
    Fixture(std::vector<std::pair<std::uint32_t, std::uint32_t>> ranges = {{0, 16}},
            std::string layout = "catalog-layout-all-v1")
        : store(directory.path / "master", {}, std::chrono::hours(1)), space(configure(store)) {
        for (unsigned i = 0; i < voters.size(); ++i) {
            voters[i] = std::make_shared<Voter>(directory.path / ("voter-" + std::to_string(i)));
            replicas.push_back(voters[i]);
        }
        primary = make_shard("primary"); primary->bootstrap(); primary->campaign();
        db = std::make_unique<chunkstore::kv::DB>(*primary);
        catalog = std::make_unique<chunkstore::meta::Shard>(*db, store, 0, 16, std::move(ranges), std::move(layout));
    }
    std::unique_ptr<fha::Instance> make_shard(const std::string& node, const std::string& root = chunkstore::metaspace::root(0)) {
        return std::make_unique<fha::Instance>(replicas, root, node, fha::max_chunk_bytes, std::make_unique<fha::KvFsm>(), &clock);
    }
    void heal() { for (auto& voter : voters) { voter->online = true; voter->lose_log_reply = false; } }
};

wire::CreateBlobRequest create_request(unsigned count = 3, const std::string& token = {}, unsigned shard = 0) {
    wire::CreateBlobRequest request;
    request.set_space("logs"); request.set_preallocate_chunks(count); request.set_shard_id(shard); request.set_request_id(token);
    return request;
}
wire::CreateBlobResponse create(chunkstore::meta::Shard& catalog, unsigned count = 3, const std::string& token = {}, unsigned shard = 0) {
    wire::CreateBlobResponse result; catalog.create_blob(create_request(count, token, shard), result); return result;
}
wire::AllocateChunksRequest extension(std::uint64_t sequence, unsigned count = 2, const std::string& token = {}) {
    wire::AllocateChunksRequest request;
    request.set_name("logs"); request.set_seq_id(sequence); request.set_count(count); request.set_request_id(token); return request;
}
wire::AllocateChunksResponse extend(chunkstore::meta::Shard& catalog, const wire::AllocateChunksRequest& request) {
    wire::AllocateChunksResponse result; catalog.allocate_chunks(request, result); return result;
}
wire::GetBlobResponse get(chunkstore::meta::Shard& catalog, std::uint64_t sequence, bool stale = false) {
    wire::GetBlobRequest request; request.set_space("logs"); request.set_seq_id(sequence); request.set_allow_stale(stale);
    wire::GetBlobResponse result; catalog.get_blob(request, result); return result;
}
wire::ListBlobChunksResponse page(chunkstore::meta::Shard& catalog, const wire::ListBlobChunksRequest& request) {
    wire::ListBlobChunksResponse result; catalog.list_blob_chunks(request, result); return result;
}
std::vector<std::string> ids(const google::protobuf::RepeatedPtrField<wire::ChunkRoute>& routes) {
    std::vector<std::string> result;
    for (const auto& route : routes) result.push_back(route.chunk_id());
    return result;
}
std::uint64_t cursor(const std::string& id) { return chunkstore::hash_index56(chunkstore::ChunkId::parse(id).index); }
template<class Response, class Operation> void rejected(Response& response, wire::Code code, Operation&& operation) {
    const auto before = response.SerializeAsString();
    check(unit::expect<master::Error>(operation).code() == code, "unexpected catalog rejection code");
    check(response.SerializeAsString() == before, "rejected catalog operation exposed a partial response");
}

void create_records_metadata_and_ordered_pages() {
    Fixture f; const auto created = create(*f.catalog, 5, "create:ordered");
    const auto sequence = created.blob().seq_id();
    check(created.chunks_size() == 5 && created.blob().space_id() == f.space.id() &&
          created.blob().space_name() == "logs" && created.blob().chunk_count() == 5 && created.blob().revision() == 1 &&
          created.blob().shard_id() == 0 && created.blob().created_unix_ms() != 0,
          "created Blob metadata is incomplete");
    check(created.blob().spec().SerializeAsString() == f.space.spec().SerializeAsString() &&
          created.has_next_cursor() && created.blob().next_cursor() == created.next_cursor(), "Blob specification or continuation was not saved");
    const auto metadata = get(*f.catalog, sequence);
    check(metadata.blob().SerializeAsString() == created.blob().SerializeAsString() && metadata.leader() &&
          metadata.applied_lsn() == f.primary->status().last_applied, "strong metadata read differs from committed allocation");
    wire::ListBlobChunksRequest query; query.set_seq_id(sequence); query.set_space("logs"); query.set_limit(2);
    std::vector<std::string> listed;
    for (unsigned n = 0; n < 4; ++n) {
        const auto result = page(*f.catalog, query);
        check(result.blob().chunk_count() == 5 && result.chunk_ids_size() <= 2, "page lost Blob metadata or exceeded limit");
        listed.insert(listed.end(), result.chunk_ids().begin(), result.chunk_ids().end());
        if (!result.has_next_after_cursor()) break;
        check(!result.chunk_ids().empty() && result.next_after_cursor() == cursor(result.chunk_ids(result.chunk_ids_size() - 1)),
              "continuation is not the exclusive last returned hash cursor");
        query.set_after_cursor(result.next_after_cursor());
    }
    check(listed == ids(created.chunks()), "pagination duplicated, omitted, or reordered issued IDs");
    for (std::size_t i = 1; i < listed.size(); ++i) check(cursor(listed[i - 1]) < cursor(listed[i]), "Chunk catalog is not cursor ordered");
    query.set_after_cursor(cursor(listed.back()));
    check(page(*f.catalog, query).chunk_ids().empty(), "exclusive final cursor repeated an ID");
    check(f.store.legacy_blob_sequence_high_water() == 0, "FHA catalog consumed legacy sequence reservations");
}

void create_retry_tokens_are_idempotent_and_parameter_bound() {
    Fixture f; const auto request = create_request(4, "create-once");
    wire::CreateBlobResponse first; f.catalog->create_blob(request, first);
    const auto applied = f.primary->status().last_applied;
    wire::CreateBlobResponse retry; f.catalog->create_blob(request, retry);
    check(retry.SerializeAsString() == first.SerializeAsString() && f.primary->status().last_applied == applied,
          "identical create retry issued another Blob or business log record");
    auto changed = request; changed.set_preallocate_chunks(3);
    rejected(retry, wire::CONFLICT, [&] { f.catalog->create_blob(changed, retry); });
    changed = request; changed.set_space("other");
    rejected(retry, wire::CONFLICT, [&] { f.catalog->create_blob(changed, retry); });
    check(f.primary->status().last_applied == applied, "conflicting retry modified the FSM");
    check(create(*f.catalog, 1, "another-request").blob().seq_id() != first.blob().seq_id(), "independent create reused seq ID");
}

void zero_chunk_blobs_and_persisted_continuations() {
    Fixture f;
    wire::AllocateBlobsRequest request; request.set_name("logs"); request.set_count(3); request.set_shard_id(0); request.set_request_id("reserve-three");
    wire::AllocateBlobsResponse allocated; f.catalog->allocate_blobs(request, allocated);
    check(allocated.blobs_size() == 3, "AllocateBlobs did not create requested metadata records");
    const auto applied = f.primary->status().last_applied;
    wire::AllocateBlobsResponse retry; f.catalog->allocate_blobs(request, retry);
    check(retry.SerializeAsString() == allocated.SerializeAsString() && f.primary->status().last_applied == applied,
          "AllocateBlobs retry duplicated sequence allocation");
    std::set<std::uint64_t> sequences;
    for (const auto& blob : allocated.blobs()) {
        check(sequences.insert(blob.seq_id()).second && blob.chunk_count() == 0 && blob.revision() == 1 &&
              blob.has_next_cursor() && blob.next_cursor() == blob.start_cursor(), "zero-chunk Blob has invalid state");
        check(get(*f.catalog, blob.seq_id()).blob().SerializeAsString() == blob.SerializeAsString(), "zero-chunk Blob was not persisted");
        wire::ListBlobChunksRequest query; query.set_space("logs"); query.set_seq_id(blob.seq_id());
        check(page(*f.catalog, query).chunk_ids().empty(), "zero-chunk Blob has fabricated ChunkIDs");
    }
    const auto sequence = allocated.blobs(0).seq_id();
    const auto first = extend(*f.catalog, extension(sequence, 2));
    const auto second = extend(*f.catalog, extension(sequence, 3));
    std::set<std::string> chunks;
    for (const auto& route : first.chunks()) check(chunks.insert(route.chunk_id()).second, "first extension repeated ID");
    for (const auto& route : second.chunks()) check(chunks.insert(route.chunk_id()).second, "omitted cursor restarted the Blob allocation");
    check(cursor(first.chunks(0).chunk_id()) == allocated.blobs(0).start_cursor() &&
          cursor(second.chunks(0).chunk_id()) == first.next_cursor(), "extension did not use persisted cursor");
    const auto state = get(*f.catalog, sequence).blob();
    check(state.chunk_count() == 5 && state.revision() == 3 && state.next_cursor() == second.next_cursor(), "extension did not atomically update Blob metadata");
}

void chunk_batch_retries_survive_new_pg_bindings() {
    Fixture f; const auto created = create(*f.catalog, 3);
    auto request = extension(created.blob().seq_id(), 4, "extend-once"); request.set_start_cursor(created.next_cursor());
    const auto first = extend(*f.catalog, request); const auto applied = f.primary->status().last_applied;
    wire::BindPGsRequest bind; bind.set_name("logs"); bind.set_start(200); bind.set_count(200);
    wire::SpaceResponse space; f.store.bind_pgs(bind, space);
    const auto retry = extend(*f.catalog, request);
    check(ids(retry.chunks()) == ids(first.chunks()) && retry.next_cursor() == first.next_cursor() &&
          f.primary->status().last_applied == applied, "PG binding change altered recorded extension retry");
    auto cursor_only = request; cursor_only.clear_request_id();
    check(ids(extend(*f.catalog, cursor_only).chunks()) == ids(first.chunks()), "explicit old cursor did not replay exact recorded batch");
    auto initial = extension(created.blob().seq_id(), 3); initial.set_start_cursor(created.blob().start_cursor());
    check(ids(extend(*f.catalog, initial).chunks()) == ids(created.chunks()), "initial CreateBlob batch cannot be replayed");
    auto wrong = request; wrong.set_count(2);
    wire::AllocateChunksResponse rejected_result = retry;
    rejected(rejected_result, wire::CONFLICT, [&] { f.catalog->allocate_chunks(wrong, rejected_result); });
    wrong = cursor_only; wrong.set_count(2);
    rejected(rejected_result, wire::CONFLICT, [&] { f.catalog->allocate_chunks(wrong, rejected_result); });
    wrong = extension(created.blob().seq_id(), 1); wrong.set_start_cursor(first.next_cursor() + 1);
    rejected(rejected_result, wire::CONFLICT, [&] { f.catalog->allocate_chunks(wrong, rejected_result); });
    check(get(*f.catalog, created.blob().seq_id()).blob().chunk_count() == 7, "batch replay allocated duplicate chunks");
}

void snapshot_and_takeover_restore_catalog_and_dedup() {
    Fixture f; const auto request = create_request(3, "before-checkpoint");
    wire::CreateBlobResponse created; f.catalog->create_blob(request, created);
    f.primary->snapshot();
    const auto more = extend(*f.catalog, extension(created.blob().seq_id(), 2, "after-checkpoint"));
    const auto expected = get(*f.catalog, created.blob().seq_id()).blob();
    const auto lsn = f.primary->status().last_applied;
    auto replacement = f.make_shard("replacement"); replacement->campaign();
    chunkstore::kv::DB database(*replacement);
    chunkstore::meta::Shard catalog(database, f.store, 0, 16, {{0, 16}}, "catalog-layout-all-v1");
    const auto recovered = get(catalog, created.blob().seq_id());
    check(recovered.blob().SerializeAsString() == expected.SerializeAsString() && recovered.applied_lsn() == lsn,
          "checkpoint plus log replay lost Blob metadata");
    wire::ListBlobChunksRequest query; query.set_space("logs"); query.set_seq_id(created.blob().seq_id());
    auto expected_ids = ids(created.chunks()); const auto more_ids = ids(more.chunks());
    expected_ids.insert(expected_ids.end(), more_ids.begin(), more_ids.end());
    const auto listed = page(catalog, query);
    check(std::vector<std::string>(listed.chunk_ids().begin(), listed.chunk_ids().end()) == expected_ids,
          "checkpoint plus replay lost issued ChunkIDs");
    wire::CreateBlobResponse retry; catalog.create_blob(request, retry);
    check(retry.blob().seq_id() == created.blob().seq_id() && ids(retry.chunks()) == ids(created.chunks()) &&
          replacement->status().last_applied == lsn, "takeover lost create request deduplication");
    check(create(catalog, 1).blob().seq_id() > created.blob().seq_id(), "takeover reused sequence allocator cursor");
}

void follower_reads_are_explicitly_stale_and_old_leader_is_fenced() {
    Fixture f; const auto created = create(*f.catalog, 2, "cached-create"); f.primary->heartbeat();
    auto follower = f.make_shard("follower"); follower->catch_up();
    chunkstore::kv::DB database(*follower);
    chunkstore::meta::Shard standby(database, f.store, 0, 16, {{0, 16}}, "catalog-layout-all-v1");
    const auto initial = get(standby, created.blob().seq_id(), true);
    check(!initial.leader() && initial.blob().chunk_count() == 2, "standby stale read returned wrong state/role");
    unit::expect<std::exception>([&] { (void)get(standby, created.blob().seq_id()); });
    extend(*f.catalog, extension(created.blob().seq_id(), 1));
    check(get(standby, created.blob().seq_id(), true).blob().chunk_count() == 2, "stale read silently queried primary state");
    f.primary->heartbeat(); follower->catch_up();
    check(get(standby, created.blob().seq_id(), true).blob().chunk_count() == 3, "follower did not apply Blob extension");
    follower->campaign();
    extend(standby, extension(created.blob().seq_id(), 1));
    wire::CreateBlobResponse rejected_result; rejected_result.mutable_blob()->set_seq_id(999);
    const auto before = rejected_result.SerializeAsString();
    const auto request = create_request(2, "cached-create");
    unit::expect<std::exception>([&] { f.catalog->create_blob(request, rejected_result); });
    check(rejected_result.SerializeAsString() == before,
          "cached retry published stale metadata after takeover");
    unit::expect<chunkstore::fha::Conflict>([&] { (void)f.primary->check_read_lease(); });
    unit::expect<std::exception>([&] { (void)get(*f.catalog, created.blob().seq_id()); });
    check(get(standby, created.blob().seq_id()).blob().chunk_count() == 4, "new primary lost its acknowledged extension");
}

void unknown_quorum_write_is_atomic_and_retryable_after_recovery() {
    for (const bool lose_replies : {false, true}) {
    Fixture f; const auto existing = create(*f.catalog, 1);
    const auto applied = f.primary->status().last_applied;
    for (unsigned i = 0; i < 3; ++i) {
        if (lose_replies) f.voters[i]->lose_log_reply = true;
        else f.voters[i]->online = false;
    }
    const auto request = create_request(4, "uncertain-create");
    wire::CreateBlobResponse failed; failed.mutable_blob()->set_seq_id(999);
    const auto before = failed.SerializeAsString();
    unit::expect<std::exception>([&] { f.catalog->create_blob(request, failed); });
    check(failed.SerializeAsString() == before && f.primary->status().last_applied == applied && !f.primary->status().leader,
          "unacknowledged catalog transaction was partially applied or returned");
    check(get(*f.catalog, existing.blob().seq_id(), true).blob().chunk_count() == 1, "uncertain transaction changed unrelated Blob");
    f.heal();
    auto recovered = f.make_shard("recovered"); recovered->campaign();
    check(recovered->status().last_applied == applied + 1, "recovery did not adopt the persisted atomic catalog transaction");
    chunkstore::kv::DB database(*recovered);
    chunkstore::meta::Shard catalog(database, f.store, 0, 16, {{0, 16}}, "catalog-layout-all-v1");
    const auto recovered_lsn = recovered->status().last_applied;
    wire::CreateBlobResponse retry; catalog.create_blob(request, retry);
    check(retry.blob().seq_id() != existing.blob().seq_id() && retry.chunks_size() == 4 &&
          recovered->status().last_applied == recovered_lsn && get(catalog, retry.blob().seq_id()).blob().chunk_count() == 4,
          "uncertain transaction recovery lost atomic Blob/Chunk records or deduplication");
    wire::CreateBlobResponse repeated; catalog.create_blob(request, repeated);
    check(repeated.blob().seq_id() == retry.blob().seq_id() && ids(repeated.chunks()) == ids(retry.chunks()) &&
          recovered->status().last_applied == recovered_lsn, "recovered request token allocated twice");
    }
}

void locate_rejects_unissued_ids_inside_valid_namespace() {
    Fixture f; const auto created = create(*f.catalog, 2);
    wire::LocateChunkRequest request; request.set_name("logs"); request.set_chunk_id(created.chunks(0).chunk_id());
    wire::LocateChunkResponse located; f.catalog->locate_chunk(request, located);
    check(located.chunk().chunk_id() == created.chunks(0).chunk_id(), "issued ID cannot be located");
    const auto forged = chunkstore::ChunkId(created.blob().seq_id(), static_cast<std::uint8_t>(created.blob().space_id()),
        chunkstore::unhash_index56(created.next_cursor())).str();
    request.set_chunk_id(forged);
    rejected(located, wire::NOT_FOUND, [&] { f.catalog->locate_chunk(request, located); });
    const auto unknown_blob = chunkstore::ChunkId(created.blob().seq_id() + 10000,
        static_cast<std::uint8_t>(created.blob().space_id()), chunkstore::ChunkId::parse(created.chunks(0).chunk_id()).index).str();
    request.set_chunk_id(unknown_blob);
    rejected(located, wire::NOT_FOUND, [&] { f.catalog->locate_chunk(request, located); });
}

void shards_allocate_globally_unique_hash_owned_sequences() {
    Fixture f({{0, 8}}, "catalog-layout-split-v1");
    auto second = f.make_shard("second", chunkstore::metaspace::root(1)); second->bootstrap(); second->campaign();
    chunkstore::kv::DB database(*second);
    chunkstore::meta::Shard catalog(database, f.store, 1, 16, {{8, 16}}, "catalog-layout-split-v1");
    std::set<std::uint64_t> sequences; std::set<std::string> chunks;
    for (unsigned i = 0; i < 20; ++i) for (unsigned shard = 0; shard < 2; ++shard) {
        const auto result = create(shard ? catalog : *f.catalog, 2, "request-" + std::to_string(i), shard);
        const auto bucket = chunkstore::hash_chunk_index(result.blob().seq_id()) % 16;
        check((shard ? bucket >= 8 : bucket < 8) && result.blob().shard_id() == shard &&
              sequences.insert(result.blob().seq_id()).second, "shards issued colliding or incorrectly routed sequences");
        for (const auto& chunk : result.chunks()) check(chunks.insert(chunk.chunk_id()).second, "shards issued colliding ChunkIDs");
    }
    check(sequences.size() == 40 && f.store.legacy_blob_sequence_high_water() == 0, "split allocators depended on local global reservation");
}

void changed_space_identity_specification_and_layout_are_rejected() {
    Fixture f; const auto created = create(*f.catalog, 1);
    const auto applied = f.primary->status().last_applied;
    for (const bool changed_id : {true, false}) {
        master::Store other(f.directory.path / (changed_id ? "different-id" : "different-spec"), {}, std::chrono::hours(1));
        configure(other, changed_id, changed_id ? 65536 : 131072);
        chunkstore::meta::Shard conflicting(*f.db, other, 0, 16, {{0, 16}}, "catalog-layout-all-v1");
        wire::AllocateChunksResponse response; response.add_chunks()->set_chunk_id("sentinel");
        const auto request = extension(created.blob().seq_id(), 1);
        rejected(response, wire::CONFLICT, [&] { conflicting.allocate_chunks(request, response); });
        wire::CreateBlobResponse created_response; created_response.mutable_blob()->set_seq_id(999);
        const auto new_blob = create_request(1);
        rejected(created_response, wire::CONFLICT, [&] { conflicting.create_blob(new_blob, created_response); });
        wire::AllocateBlobsRequest reserve; reserve.set_name("logs"); reserve.set_count(2); reserve.set_shard_id(0);
        wire::AllocateBlobsResponse reserved; reserved.add_blobs()->set_seq_id(999);
        rejected(reserved, wire::CONFLICT, [&] { conflicting.allocate_blobs(reserve, reserved); });
        check(f.primary->status().last_applied == applied, "mismatched local Space mutated replicated Blob");
    }
    // Validation may occur at construction or the first operation, but the
    // persisted layout must forbid a different allocator from making progress.
    unit::expect<std::exception>([&] {
        chunkstore::meta::Shard conflicting(*f.db, f.store, 0, 16, {{0, 16}}, "different-routing-layout");
        (void)create(conflicting, 1);
    });
    check(f.primary->status().last_applied == applied, "layout change wrote another allocator state");
    check(create(*f.catalog, 1).blob().seq_id() > created.blob().seq_id(), "rejected configuration poisoned original allocator");
}

void invalid_requests_leave_response_and_allocator_unchanged() {
    Fixture f; wire::CreateBlobResponse response; response.mutable_blob()->set_seq_id(999);
    const auto applied = f.primary->status().last_applied;
    for (const auto count : {0u, 1025u}) {
        const auto request = create_request(count);
        rejected(response, wire::INVALID_ARGUMENT, [&] { f.catalog->create_blob(request, response); });
    }
    for (const auto& token : {std::string(129, 'x'), std::string("has space"), std::string("binary\0token", 12)}) {
        const auto request = create_request(1, token);
        rejected(response, wire::INVALID_ARGUMENT, [&] { f.catalog->create_blob(request, response); });
    }
    auto wrong = create_request(1); wrong.set_shard_id(1);
    rejected(response, wire::CONFLICT, [&] { f.catalog->create_blob(wrong, response); });
    check(f.primary->status().last_applied == applied, "invalid create consumed a sequence or business LSN");
    const auto created = create(*f.catalog, 1);
    check(created.blob().seq_id() == 1, "invalid requests advanced initial sequence cursor");
    wire::ListBlobChunksRequest list; list.set_space("logs"); list.set_seq_id(created.blob().seq_id()); list.set_limit(1025);
    wire::ListBlobChunksResponse listed; listed.add_chunk_ids("sentinel");
    rejected(listed, wire::INVALID_ARGUMENT, [&] { f.catalog->list_blob_chunks(list, listed); });
    wire::GetBlobRequest query; query.set_space("logs"); query.set_seq_id(0);
    wire::GetBlobResponse result; result.mutable_blob()->set_seq_id(999);
    rejected(result, wire::INVALID_ARGUMENT, [&] { f.catalog->get_blob(query, result); });
}
void finalized_lengths_survive_checkpoint_and_takeover() {
    Fixture f; const auto created = create(*f.catalog, 2, "finalize-create");
    wire::FinalizeChunkRequest request; request.set_space("logs");
    request.set_chunk_id(created.chunks(0).chunk_id()); request.set_length(7); request.set_freeze_pending(true);
    wire::FinalizeChunkResponse response; f.catalog->finalize_chunk(request, response);
    check(response.closed().length() == 7 && response.closed().freeze_pending(), "failed Freeze boundary not recorded");
    f.catalog->finalize_chunk(request, response); // Natural idempotency, no request table needed.
    auto invalid = request; invalid.set_length(8);
    rejected(response, wire::CONFLICT, [&] { f.catalog->finalize_chunk(invalid, response); });
    invalid = request; invalid.set_length(65537);
    rejected(response, wire::INVALID_ARGUMENT, [&] { f.catalog->finalize_chunk(invalid, response); });
    invalid = request; invalid.set_chunk_id(chunkstore::ChunkId(created.blob().seq_id(), static_cast<std::uint8_t>(created.blob().space_id()), chunkstore::unhash_index56(9999999)).str());
    rejected(response, wire::NOT_FOUND, [&] { f.catalog->finalize_chunk(invalid, response); });
    auto replay = create(*f.catalog, 2, "finalize-create");
    check(replay.chunks(0).has_closed() && replay.chunks(0).closed().length() == 7, "allocation retry reopened a finalized Chunk");
    f.primary->snapshot();
    auto follower = f.make_shard("finalize-follower"); follower->catch_up();
    chunkstore::kv::DB database(*follower);
    chunkstore::meta::Shard standby(database, f.store, 0, 16, {{0, 16}}, "catalog-layout-all-v1");
    wire::ListBlobChunksRequest query; query.set_space("logs"); query.set_seq_id(created.blob().seq_id()); query.set_allow_stale(true);
    const auto listed = page(standby, query);
    check(listed.closed_chunks_size() == 1 && listed.closed_chunks(0).length() == 7 && listed.closed_chunks(0).freeze_pending(),
          "follower/checkpoint lost logical extent");
    follower->campaign();
    request.set_freeze_pending(false); standby.finalize_chunk(request, response);
    request.set_freeze_pending(true); standby.finalize_chunk(request, response);
    check(!response.closed().freeze_pending(), "retry regressed a confirmed Freeze to pending");
    wire::LocateChunkRequest locate; locate.set_name("logs"); locate.set_chunk_id(request.chunk_id());
    wire::LocateChunkResponse located; standby.locate_chunk(locate, located);
    check(located.chunk().has_closed() && located.chunk().closed().length() == 7, "locate lost logical boundary");
    unit::expect<std::exception>([&] { f.catalog->finalize_chunk(request, response); });
    request.set_chunk_id(created.chunks(1).chunk_id()); request.set_length(0);
    standby.finalize_chunk(request, response);
    check(response.has_closed() && response.closed().length() == 0, "zero logical length treated as unset");
}
} // namespace

int main() {
    return unit::run({
        {"finalized lengths and takeover", finalized_lengths_survive_checkpoint_and_takeover},
        {"create_metadata_and_ordered_pages", create_records_metadata_and_ordered_pages},
        {"create_retry_tokens", create_retry_tokens_are_idempotent_and_parameter_bound},
        {"zero_chunk_blobs_and_continuations", zero_chunk_blobs_and_persisted_continuations},
        {"batch_retry_after_pg_binding", chunk_batch_retries_survive_new_pg_bindings},
        {"snapshot_takeover_and_dedup", snapshot_and_takeover_restore_catalog_and_dedup},
        {"follower_reads_and_old_leader_fencing", follower_reads_are_explicitly_stale_and_old_leader_is_fenced},
        {"uncertain_quorum_catalog_write", unknown_quorum_write_is_atomic_and_retryable_after_recovery},
        {"locate_requires_issued_id", locate_rejects_unissued_ids_inside_valid_namespace},
        {"globally_unique_shard_sequences", shards_allocate_globally_unique_hash_owned_sequences},
        {"space_and_layout_identity", changed_space_identity_specification_and_layout_are_rejected},
        {"invalid_requests_are_atomic", invalid_requests_leave_response_and_allocator_unchanged}});
}
