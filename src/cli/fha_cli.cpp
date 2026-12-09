#include "fha_control.pb.h"

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <google/protobuf/util/json_util.h>

#include <charconv>
#include <cstdint>
#include <iostream>
#include <fstream>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <string_view>

namespace control = fstore::fha::control::v1;
namespace wire = fstore::fha::v1;
namespace {
std::uint64_t number(std::string_view value) {
    std::uint64_t result = 0;
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
    if (error != std::errc{} || end != value.data() + value.size() || value.empty()) throw std::invalid_argument("invalid unsigned number");
    return result;
}
std::uint32_t shard_id(std::string_view value) {
    const auto result = number(value);
    if (result > std::numeric_limits<std::uint32_t>::max()) throw std::invalid_argument("shard ID exceeds uint32");
    return static_cast<std::uint32_t>(result);
}
template<class Response>
void print(const brpc::Controller& call, const Response& response) {
    if (call.Failed()) throw std::runtime_error(call.ErrorText());
    if (!response.has_status()) throw std::runtime_error("FHA response has no status");
    if (response.status().code() != wire::OK) {
        throw std::runtime_error(wire::Code_Name(response.status().code()) + ": " + response.status().message());
    }
    google::protobuf::util::JsonPrintOptions options;
    options.always_print_primitive_fields = true;
    options.preserve_proto_field_names = true;
    std::string output;
    if (!google::protobuf::util::MessageToJsonString(response, &output, options).ok()) throw std::runtime_error("cannot serialize FHA response");
    std::cout << output << '\n';
}
}
int main(int argc, char** argv) {
    try {
        if (argc < 4) throw std::invalid_argument("missing command arguments");
        const std::string_view command(argv[2]);
        const bool payload = command == "append" || command == "checkpoint";
        const int arguments = command == "transfer-leader" ? 7 : command == "set" ? 6 : command == "gc" ? 5 : (payload || command == "get" || command == "change-member" ? 5 : 4);
        if (argc != arguments) throw std::invalid_argument("incorrect argument count");
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD;
        options.connection_type = brpc::CONNECTION_TYPE_SINGLE;
        options.connect_timeout_ms = 1000;
        options.timeout_ms = 60000;
        // An ambiguous mutation must be resolved by recovery, never resubmitted
        // automatically as a second log operation.
        options.max_retry = 0;
        brpc::Channel channel;
        if (channel.Init(argv[1], &options) != 0) throw std::invalid_argument("invalid FMaster endpoint");
        control::FhaService_Stub stub(&channel);
        brpc::Controller call;
        if (command == "bootstrap") {
            control::ShardRequest request; request.set_shard_id(shard_id(argv[3]));
            control::StatusResponse response; stub.Bootstrap(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "campaign") {
            control::ShardRequest request; request.set_shard_id(shard_id(argv[3]));
            control::CampaignResponse response; stub.Campaign(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "status") {
            control::ShardRequest request; request.set_shard_id(shard_id(argv[3]));
            control::StatusResponse response; stub.Status(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "recovery-status") {
            control::ShardRequest request; request.set_shard_id(shard_id(argv[3]));
            control::RecoveryStatusResponse response; stub.RecoveryStatus(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "gc") {
            control::GarbageCollectRequest request; request.set_shard_id(shard_id(argv[3]));
            const auto budget = number(argv[4]);
            if (!budget || budget > 1024) throw std::invalid_argument("GC budget must be 1..1024");
            request.set_budget(budget);
            control::GarbageCollectResponse response; stub.CollectGarbage(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "change-member") {
            std::ifstream file(argv[4]);
            if (!file) throw std::invalid_argument("cannot read membership request JSON");
            std::string json((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
            control::ChangeMemberRequest request;
            if (!google::protobuf::util::JsonStringToMessage(json, &request).ok()) throw std::invalid_argument("invalid membership request JSON");
            request.set_shard_id(shard_id(argv[3]));
            control::StatusResponse response; stub.ChangeMember(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "transfer-leader") {
            control::TransferLeaderRequest request; request.set_shard_id(shard_id(argv[3]));
            request.set_target_node_id(argv[4]); request.set_expected_manifest_id(argv[5]); request.set_command_id(argv[6]);
            control::StatusResponse response; stub.TransferLeader(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "step-down") {
            control::ShardRequest request; request.set_shard_id(shard_id(argv[3]));
            control::StatusResponse response; stub.StepDown(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "set") {
            control::ProposeRequest request; request.set_shard_id(shard_id(argv[3]));
            request.set_key(argv[4]); request.set_value(argv[5]);
            control::DataResponse response; stub.Propose(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "get") {
            control::LocalGetRequest request; request.set_shard_id(shard_id(argv[3])); request.set_key(argv[4]);
            control::LocalGetResponse response; stub.LocalGet(&call, &request, &response, nullptr); print(call, response);
        } else if (command == "snapshot") {
            control::ShardRequest request; request.set_shard_id(shard_id(argv[3]));
            control::DataResponse response; stub.Snapshot(&call, &request, &response, nullptr); print(call, response);
        } else if (payload) {
            control::DataRequest request; request.set_shard_id(shard_id(argv[3])); request.set_data(argv[4]);
            control::DataResponse response;
            if (command == "append") stub.Append(&call, &request, &response, nullptr);
            else stub.Checkpoint(&call, &request, &response, nullptr);
            print(call, response);
        } else if (command == "route") {
            control::RouteBlobRequest request; request.set_seq_id(number(argv[3]));
            control::RouteBlobResponse response; stub.RouteBlob(&call, &request, &response, nullptr); print(call, response);
        } else throw std::invalid_argument("unknown FHA command");
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n'
                  << "usage: fha_cli HOST:PORT bootstrap|campaign|step-down|status SHARD\n"
                     "       fha_cli HOST:PORT change-member SHARD REQUEST.json\n"
                     "       fha_cli HOST:PORT transfer-leader SHARD TARGET_NODE EXPECTED_MANIFEST COMMAND_ID\n"
                     "       fha_cli HOST:PORT set SHARD KEY VALUE\n"
                     "       fha_cli HOST:PORT get SHARD KEY  (local, possibly stale)\n"
                     "       fha_cli HOST:PORT snapshot SHARD\n"
                     "       fha_cli HOST:PORT recovery-status SHARD\n"
                     "       fha_cli HOST:PORT gc SHARD BUDGET  (1..1024; preserves 24h trash)\n"
                     "       fha_cli HOST:PORT append|checkpoint SHARD PAYLOAD\n"
                     "       fha_cli HOST:PORT route SEQ_ID\n";
        return 1;
    }
}
