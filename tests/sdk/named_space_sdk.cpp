#include "common/chunk_id.hpp"
#include "sdk/fmeta_distributed_client.hpp"
#include "sdk/blob_writer.hpp"
#include "sdk/coordination_session.hpp"
#include "common/async_timer.hpp"
#include "support/unit.hpp"
#include <algorithm>
#include <iostream>
#include <map>
#include <set>

using chunkstore::meta::DistributedClient;
namespace wire = fstore::meta::v1;
using unit::check;

// Kept alive across host and master failures by named_space_onebox.py. This
// exercises cached routes/channels as well as the ordinary wire operations.
int main(int argc, char** argv) {
    try {
        if (argc != 2) throw std::invalid_argument("master endpoint required");
        DistributedClient client(argv[1], "logs", 200, 1000);
        const auto shards = client.ShardsAsync().get();
        check(shards.size() == 4, "Space must have four shards");
        std::map<std::uint32_t, std::vector<std::string>> keys;
        std::map<std::string, std::string> values;
        std::map<std::string, std::uint64_t> blobs;
        std::map<std::uint32_t, std::uint64_t> watch_from;
        std::map<std::uint32_t, wire::Notification> notifications;
        std::map<std::uint32_t, std::set<std::string>> notification_ids;
        std::map<std::uint32_t, wire::Notification> pending_notifications;
        for (auto shard : shards) {
            wire::WatchRequest watch; watch.set_shard_id(shard); watch.set_prefix("sdk/");
            watch_from[shard]=client.WatchAsync(watch).get().next_revision();
            wire::GrantLeaseRequest grant; grant.set_shard_id(shard); grant.set_session_id("sdk-a");
            grant.set_request_id("lease-a"); grant.set_ttl_ms(60000);
            auto a=client.GrantLeaseAsync(grant).get();
            check(client.GrantLeaseAsync(grant).get().lease().id()==a.lease().id(),"RPC lease retry allocated again");
            wire::LeaseRequest keep; keep.set_shard_id(shard); keep.set_lease_id(a.lease().id()); keep.set_generation(a.lease().generation()); keep.set_session_id(a.lease().session_id());
            check(client.KeepAliveAsync(keep).get().remaining_ms()>50000,"RPC lease keepalive failed");
            grant.set_request_id("lease-b"); grant.set_session_id("sdk-b"); const auto b=client.GrantLeaseAsync(grant).get();
            wire::BeginNotifyRequest begin; begin.set_shard_id(shard); begin.set_request_id("notify-complete"); begin.set_topic("blob/sdk/release"); begin.set_timeout_ms(60000);
            for (const auto& lease : {a.lease(),b.lease()}) { auto* target=begin.add_targets(); target->set_lease_id(lease.id()); target->set_generation(lease.generation()); }
            auto n=client.BeginNotifyAsync(begin).get().notification();notification_ids[shard].insert(n.id());
            check(client.BeginNotifyAsync(begin).get().notification().id()==n.id(),"RPC notify retry allocated again");
            wire::AckNotifyRequest ack; ack.set_shard_id(shard); ack.set_notify_id(n.id()); *ack.mutable_lease()=keep; ack.set_result("flushed");
            check(client.AckNotifyAsync(ack).get().notification().state()==wire::Notification::PENDING,"RPC barrier ignored missing ACK");
            ack.mutable_lease()->set_lease_id(b.lease().id()); ack.mutable_lease()->set_generation(b.lease().generation()); ack.mutable_lease()->set_session_id(b.lease().session_id());
            notifications[shard]=client.AckNotifyAsync(ack).get().notification();
            check(notifications[shard].state()==wire::Notification::COMPLETE,"RPC barrier not completed");
            begin.set_request_id("notify-pending"); n=client.BeginNotifyAsync(begin).get().notification();notification_ids[shard].insert(n.id()); ack.set_notify_id(n.id());
            pending_notifications[shard]=client.AckNotifyAsync(ack).get().notification();
        }
        for (auto shard : shards) {
            for (unsigned i = 0; keys[shard].size() < 4; ++i) {
                const auto key = "sdk/" + std::to_string(i);
                if (client.ShardFor(key) == shard) keys[shard].push_back(key);
            }
            auto& names = keys[shard]; std::sort(names.begin(), names.end());
            std::vector<wire::KVMutation> batch;
            for (const auto& key : names) {
                wire::KVMutation m; m.set_key(key); m.set_value(std::string("value\0", 6) + key);
                values[key] = m.value(); batch.push_back(std::move(m));
            }
            const auto token = "batch-" + std::to_string(shard);
            const auto lsn = client.WriteAsync(batch, token).get();
            check(client.WriteAsync(batch, token).get() == lsn, "SDK batch retry not deduplicated");
            const auto created = client.create_blob_async(names.front(), 3, "blob-" + std::to_string(shard)).get();
            check(created.blob().shard_id() == shard && created.chunks_size() == 3, "Blob routed to wrong shard");
            for (const auto& route : created.chunks()) {
                const auto id = chunkstore::ChunkId::parse(route.chunk_id());
                check(id.seq_id == created.blob().seq_id() && id.shard_id() == shard &&
                      id.local_sequence() != 0 && id.space_id == created.blob().space_id() &&
                      id.pg() == route.pg().id(), "invalid 128-bit Chunk route");
            }
            blobs[names.front()] = created.blob().seq_id();
            check(client.get_blob_async(created.blob().seq_id()).get().blob().blob_name() == names.front(), "sequence route wrong");
        }
        const std::string binary("binary\0\xff", 8);
        client.PutAsync(binary, "", "binary").get(); check(client.GetAsync(binary).get() == std::optional<std::string>(""), "empty value missing");
        client.DeleteAsync(binary, "binary-delete").get(); check(!client.GetAsync(binary).get(), "binary delete failed");
        std::vector<wire::KVMutation> crossing(2);
        crossing[0].set_key(keys[shards[0]][0]); crossing[0].set_value("must-not-apply");
        crossing[1].set_key(keys[shards[1]][0]); crossing[1].set_value("must-not-apply");
        unit::expect<std::invalid_argument>([&] { client.Write(crossing); });
        // A replacing SDK asks FMeta to close a live Chunk and persist the
        // physical length. It never supplies a guessed boundary itself.
        const auto takeover_blob=client.create_blob("takeover/blob",1,"takeover-create");
        const auto takeover_route=takeover_blob.chunks(0);
        std::vector<std::string> takeover_endpoints;
        for(const auto& replica:takeover_route.pg().replicas())takeover_endpoints.push_back(replica.endpoint());
        chunkstore::ClientOptions takeover_options;takeover_options.pg_epoch=takeover_route.pg().epoch();
        chunkstore::ReplicatedChunkClient old_sdk(takeover_endpoints,takeover_options);
        old_sdk.create_chunk(takeover_route.chunk_id(),takeover_route.space().spec().chunk_size());
        old_sdk.append(takeover_route.chunk_id(),0,"durable-before-owner-loss",0);
        const auto recovered=client.freeze_blob_chunk_async(takeover_route.chunk_id()).get();
        check(recovered.closed().length()==25 && !recovered.closed().freeze_pending(),"FMeta did not freeze and commit physical length");
        check(client.locate_chunk(takeover_route.chunk_id()).chunk().closed().length()==25,"Freeze returned before Blob length persistence");
        unit::expect<chunkstore::ReplicaCommitError>([&]{old_sdk.append(takeover_route.chunk_id(),25,"stale",0);});
        check(client.freeze_blob_chunk(takeover_route.chunk_id()).blob().revision()==recovered.blob().revision(),"FMeta Freeze retry was not idempotent");
        {
            chunkstore::meta::SessionOptions options;options.shard_id=shards[0];options.ttl_ms=3000;
            auto session=chunkstore::meta::LeaseSession::OpenAsync(client,options).get();
            const auto identity=session->identity();
            wire::BeginNotifyRequest begin;begin.set_shard_id(shards[0]);begin.set_request_id("auto-session-notify");begin.set_topic("sdk/auto");
            auto* target=begin.add_targets();target->set_lease_id(identity.lease_id());target->set_generation(identity.generation());
            const auto notice=client.BeginNotifyAsync(begin).get().notification();notification_ids[shards[0]].insert(notice.id());
            {
                chunkstore::meta::NotificationReader reader(*session,"sdk/");
                const auto delivered=reader.Next(0);check(delivered && delivered->id()==notice.id(),"SDK notification resnapshot lost existing request");
                check(session->AckAsync(notice.id(),"executed").get().notification().state()==wire::Notification::COMPLETE,"SDK execution ACK failed");
                // Drive the same owner loop past the original TTL. No caller
                // KeepAlive and no hidden heartbeat OS thread.
                auto wait=[]()->chunkstore::async::Task<void>{co_await chunkstore::async::Timer(std::chrono::milliseconds(3300));};
                wait().get();session->CheckLive();
                check(session->identity().lease_id()==identity.lease_id(),"SDK renewal replaced session identity");
            }
            session->Close();
        }
        std::string handed_off_chunk, handoff_notification;
        std::uint32_t handoff_shard=0;
        std::uint64_t handoff_blob_revision=0;
        {
            auto cooperative=chunkstore::BlobWriter::create_async(argv[1],"logs","handoff/blob","handoff-create").get();
            const auto old_id=cooperative->chunk_id();
            handed_off_chunk=old_id;
            chunkstore::meta::SessionOptions options;options.shard_id=client.ShardFor("handoff/blob");options.ttl_ms=3000;
            handoff_shard=options.shard_id;
            auto old_session=chunkstore::meta::LeaseSession::OpenAsync(client,options).get();
            auto new_session=chunkstore::meta::LeaseSession::OpenAsync(client,options).get();
            wire::BeginNotifyRequest begin;begin.set_shard_id(options.shard_id);begin.set_request_id("live-handoff");begin.set_topic("blob.handoff");begin.set_payload(old_id);
            const auto old_identity=old_session->identity();auto* target=begin.add_targets();target->set_lease_id(old_identity.lease_id());target->set_generation(old_identity.generation());
            const auto round=client.BeginNotifyAsync(begin).get().notification();notification_ids[options.shard_id].insert(round.id());
            handoff_notification=round.id();
            {
                chunkstore::meta::NotificationReader reader(*old_session,"blob.handoff");
                check(reader.Next(0)->id()==round.id(),"old SDK did not receive handoff");
                auto append=cooperative->append_async(std::string("handoff-data"));
                auto handoff=cooperative->handoff_async(*old_session,round.id());
                unit::expect<std::logic_error>([&]{cooperative->append("rejected");});
                append.get();const auto done=handoff.get();
                check(done.notification().state()==wire::Notification::COMPLETE && done.notification().acknowledgements(0).blob_handoff().length()==12,"handoff did not drain the prior append");
                wire::GetNotifyRequest get;get.set_shard_id(options.shard_id);get.set_notify_id(round.id());
                const auto received=client.GetNotifyAsync(get).get();
                new_session->CheckLive();check(received.notification().acknowledgements(0).blob_handoff().length()==12,"new SDK lost transferred length");
                check(client.locate_chunk(old_id).chunk().closed().length()==12,"ACK preceded BlobMeta length apply");
                handoff_blob_revision=client.get_blob("handoff/blob").blob().revision();
                check(cooperative->handoff_async(*old_session,round.id()).get().notification().state()==wire::Notification::COMPLETE,"live handoff retry failed");
                unit::expect<std::logic_error>([&]{cooperative->append("stale");});
            }
            old_session->Close();new_session->Close();
        }
        auto writer_owner = chunkstore::BlobWriter::create_async(argv[1], "logs", "writer/blob", "writer-create").get();
        auto& writer = *writer_owner;
        writer.append_async(std::string("abc")).get();
        const auto abandoned = writer.chunk_id();
        const auto old_route = client.locate_chunk(abandoned).chunk();
        chunkstore::ClientOptions writer_options; writer_options.pg_epoch = old_route.pg().epoch();
        // Real storage rejection on one healthy replica; the other two append.
        chunkstore::ChunkClient(old_route.pg().replicas(0).endpoint(), writer_options).freeze_chunk(abandoned, 3);
        writer.append_async(std::string("def")).get(); writer.close_async().get();
        const auto replacement = writer.chunk_id();
        check(abandoned != replacement && writer.length() == 6, "real BlobWriter did not replace the failed Chunk");
        // A suspended Watch must not block the Put which wakes it, nor the
        // owner's background heartbeats. SDK resumes from the returned cursor.
        wire::WatchRequest waiting; waiting.set_shard_id(shards[0]); waiting.set_prefix(keys[shards[0]][0]);
        waiting.set_from_revision(client.Watch(waiting).next_revision()); waiting.set_wait_ms(2000);
        auto pending_watch=client.WatchAsync(waiting);
        const auto watched_key=keys[shards[0]][0]; const auto written=client.PutAsync(watched_key,values[watched_key],"wake-watch").get();
        const auto awakened=pending_watch.get();
        check(awakened.batches_size()==1 && awakened.batches(0).revision()==written,"RPC Watch blocked writer or lost wakeup");
        const auto verify = [&] {
            check(client.locate_chunk(takeover_route.chunk_id()).chunk().closed().length()==25,"takeover length lost on FMeta failover");
            check(client.get_blob("takeover/blob").blob().revision()==recovered.blob().revision(),
                  "takeover changed the persisted Freeze revision");
            check(chunkstore::read_blob_chunk(client,takeover_route.chunk_id(),0,25).to_string()=="durable-before-owner-loss",
                  "takeover lost physical data behind the persisted length");
            wire::GetNotifyRequest handoff_get;handoff_get.set_shard_id(handoff_shard);handoff_get.set_notify_id(handoff_notification);
            const auto handoff=client.GetNotifyAsync(handoff_get).get().notification();
            check(handoff.state()==wire::Notification::COMPLETE && handoff.acknowledgements_size()==1,
                  "takeover lost completed Blob handoff");
            const auto& receipt=handoff.acknowledgements(0).blob_handoff();
            check(receipt.chunk_id()==handed_off_chunk && receipt.length()==12 && receipt.writer_stopped(),
                  "takeover changed the durable handoff receipt");
            check(client.locate_chunk(handed_off_chunk).chunk().closed().length()==12 &&
                  client.get_blob("handoff/blob").blob().revision()==handoff_blob_revision,
                  "handoff ACK and Blob metadata diverged after takeover");
            check(chunkstore::read_blob_chunk(client,handed_off_chunk,0,12).to_string()=="handoff-data",
                  "handoff data no longer matches the transferred length");
            for (auto shard : shards) {
                wire::KVScanRequest snapshot; snapshot.set_shard_id(shard); snapshot.set_domain(wire::WatchRequest::NOTIFICATIONS); snapshot.set_limit(1);
                std::set<std::string> found_ids;
                for (;;) {
                    const auto page=client.ScanCoordinationAsync(snapshot).get();
                    for(const auto& entry:page.entries()) { wire::Notification parsed; check(parsed.ParseFromString(entry.value()) && parsed.id()==entry.key(),"control resnapshot returned invalid protobuf");check(found_ids.insert(parsed.id()).second,"control resnapshot repeated notification"); }
                    if(!page.has_next_after()) break;
                    snapshot.set_start_after(page.next_after());
                }
                check(found_ids==notification_ids.at(shard),"control resnapshot lost notification records after takeover");
                wire::GetNotifyRequest get; get.set_shard_id(shard); get.set_notify_id(notifications[shard].id());
                const auto round=client.GetNotifyAsync(get).get().notification();
                check(round.state()==wire::Notification::COMPLETE && round.acknowledgements_size()==2,"failover lost completed barrier");
                get.set_notify_id(pending_notifications[shard].id()); const auto pending=client.GetNotifyAsync(get).get().notification();
                check(pending.state()!=wire::Notification::COMPLETE && pending.acknowledgements_size()==1,"failover fabricated target ACK");
                wire::WatchRequest watch; watch.set_shard_id(shard); watch.set_prefix("sdk/"); watch.set_from_revision(watch_from[shard]); watch.set_limit(1);
                bool saw_batch=false;
                for (;;) {
                    const auto page=client.WatchAsync(watch).get(); check(page.status().code()==fstore::master::v1::OK,"tiny replay history unexpectedly compacted");
                    for (const auto& batch:page.batches()) {
                        if (batch.events_size()==4) saw_batch=true;
                        for(const auto& event:batch.events()) check(event.value()==values.at(event.key()),"watch replay differs from committed data");
                    }
                    if (!page.more()) break;
                    check(page.next_revision()>watch.from_revision(),"filtered watch page did not advance"); watch.set_from_revision(page.next_revision());
                }
                check(saw_batch,"reconnect/failover lost atomic four-key event");
            }
            const auto chunks = client.list_blob_chunks_async(writer.seq_id()).get();
            check(chunks.chunk_ids_size() == 2 && chunks.closed_chunks_size() == 2, "Blob extents lost during takeover");
            for (const auto& extent : chunks.closed_chunks()) check(extent.length() == 3, "logical boundary changed");
            check(chunkstore::read_blob_chunk(client, abandoned, 0, 3).to_string() == "abc" &&
                  chunkstore::read_blob_chunk(client, replacement, 0, 3).to_string() == "def", "Blob prefix/replacement data differs");
            unit::expect<std::out_of_range>([&] { chunkstore::read_blob_chunk(client, abandoned, 3, 3); });
            std::vector<chunkstore::async::Task<std::optional<std::string>>> reads;
            for (const auto& [key, value] : values) { (void)value; reads.push_back(client.GetAsync(key)); }
            std::size_t cursor = 0;
            for (const auto& [key, value] : values) { (void)key; check(reads[cursor++].get() == std::optional(value), "KV changed after failure"); }
            for (const auto& [name, seq] : blobs) {
                check(client.get_blob(name).blob().seq_id() == seq, "name index changed");
                check(client.list_blob_chunks(seq).chunk_ids_size() == 3, "Blob chunks changed");
            }
            for (auto shard : shards) {
                std::vector<std::string> scanned; std::optional<std::string> after;
                for (;;) {
                    const auto page = client.ScanAsync(shard, "sdk/", after, 2).get();
                    for (const auto& e : page.entries()) { scanned.push_back(e.key()); check(e.value() == values.at(e.key()), "scan value mismatch"); }
                    if (!page.has_next_after()) break;
                    after = page.next_after();
                }
                check(scanned == keys[shard], "scan pagination lost/repeated keys");
            }
        };
        verify(); std::cout << "READY" << std::endl;
        std::string action;
        while (std::getline(std::cin, action)) {
            if (action == "refresh") {
                client.Refresh();
                for (auto shard : shards) { const auto& key = keys[shard][0]; client.Put(key, values[key], "after-failover-" + std::to_string(shard)); }
            } else if (action != "verify") throw std::invalid_argument("unknown test phase");
            verify(); std::cout << "PASS " << action << std::endl;
        }
        return 0;
    } catch (const std::exception& error) { std::cerr << error.what() << std::endl; return 1; }
}
