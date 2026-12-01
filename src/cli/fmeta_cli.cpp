#include "sdk/fmeta_client.hpp"
#include <google/protobuf/util/json_util.h>
#include <charconv>
#include <iostream>
#include <map>
#include <vector>
namespace {
namespace data = fstore::master::v1;
constexpr std::string_view usage =
    "usage: fmeta_cli ENDPOINT COMMAND [ARGUMENTS] [OPTIONS]\n"
    "  status\n"
    "  Pool-backed commands also require --pool=NAME; SPACE must match its backing Space.\n"
    "  blob-create SPACE [CHUNK_COUNT=1] [--shard=N] [--request-id=ID] [--blob-name=NAME]\n"
    "  blob-allocate SPACE [COUNT=1] [--shard=N] [--request-id=ID]\n"
    "  blob-get SPACE [SEQ_ID] [--blob-name=NAME] [--stale]\n"
    "  blob-chunks SPACE SEQ_ID [--after=N] [--limit=N] [--stale]\n"
    "  allocate SPACE SEQ_ID [CURSOR=auto [COUNT=1]] [--request-id=ID]\n"
    "  locate SPACE CHUNK_ID\n";
std::uint64_t number(std::string_view text) {
    std::uint64_t value; auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc{} || end != text.data() + text.size()) throw std::invalid_argument("invalid number");
    return value;
}
std::uint32_t number32(std::string_view text) { const auto n = number(text); if (n > UINT32_MAX) throw std::invalid_argument("number exceeds uint32"); return n; }
void print(const google::protobuf::Message& value) {
    google::protobuf::util::JsonPrintOptions options; options.always_print_primitive_fields = true; options.preserve_proto_field_names = true;
    std::string json; if (!google::protobuf::util::MessageToJsonString(value, &json, options).ok()) throw std::runtime_error("JSON encoding failed"); std::cout << json << '\n';
}
}
int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") { std::cout << usage; return 0; }
    try {
        if (argc < 3) throw std::invalid_argument("endpoint and command required");
        chunkstore::meta::Client client(argv[1]); const std::string command = argv[2];
        std::vector<std::string> args; std::map<std::string, std::string> options;
        for (int i = 3; i < argc; ++i) {
            const std::string text = argv[i];
            if (!text.starts_with("--")) args.push_back(text);
            else { const auto at = text.find('='); const auto key = text.substr(0, at); const auto value = at == text.npos ? "" : text.substr(at + 1);
                if (!options.emplace(key, value).second) throw std::invalid_argument("duplicate option"); }
        }
        for (const auto& [key, value] : options) { (void)value; if (key != "--shard" && key != "--request-id" && key != "--stale" && key != "--after" && key != "--limit" && key != "--blob-name" && key != "--pool") throw std::invalid_argument("unknown option"); }
        for (const auto& [key, value] : options) {
            const bool create = command == "blob-create" || command == "blob-allocate";
            const bool valid = (key == "--pool" && command != "status" && command != "blob-allocate") || (key == "--blob-name" && (command == "blob-create" || command == "blob-get")) || (key == "--shard" && create) || (key == "--request-id" && (create || command == "allocate")) ||
                (key == "--stale" && (command == "blob-get" || command == "blob-chunks")) ||
                ((key == "--after" || key == "--limit") && command == "blob-chunks");
            if (!valid || (key == "--stale" ? !value.empty() : value.empty())) throw std::invalid_argument("invalid option for command");
        }
        if (command == "status" && args.empty() && options.empty()) print(client.status());
        else if ((command == "blob-create" || command == "blob-allocate") && args.size() >= 1 && args.size() <= 2) {
            if (command == "blob-create") { data::CreateBlobRequest request; request.set_space(args[0]); request.set_preallocate_chunks(args.size() == 2 ? number32(args[1]) : 1);
                if (options.contains("--shard")) request.set_shard_id(number32(options.at("--shard")));
                if (options.contains("--request-id")) request.set_request_id(options.at("--request-id"));
                if (options.contains("--blob-name")) request.set_blob_name(options.at("--blob-name"));
                if (options.contains("--pool")) request.set_pool(options.at("--pool"));
                print(client.create_blob(request));
            } else { data::AllocateBlobsRequest request; request.set_name(args[0]); request.set_count(args.size() == 2 ? number32(args[1]) : 1);
                if (options.contains("--shard")) request.set_shard_id(number32(options.at("--shard")));
                if (options.contains("--request-id")) request.set_request_id(options.at("--request-id"));
                print(client.allocate_blobs(request));
            }
        } else if (command == "blob-get" && (args.size() == 2 || (args.size() == 1 && options.contains("--blob-name")))) {
            data::GetBlobRequest request; request.set_space(args[0]);
            if (args.size() == 2) request.set_seq_id(number(args[1]));
            if (options.contains("--blob-name")) request.set_blob_name(options.at("--blob-name"));
            request.set_allow_stale(options.contains("--stale"));
            if (options.contains("--pool")) request.set_pool(options.at("--pool"));
            print(client.get_blob(request));
        } else if (command == "blob-chunks" && args.size() == 2) {
            data::ListBlobChunksRequest request; request.set_space(args[0]); request.set_seq_id(number(args[1])); request.set_allow_stale(options.contains("--stale"));
            if (options.contains("--after")) request.set_after_cursor(number(options.at("--after")));
            if (options.contains("--limit")) request.set_limit(number32(options.at("--limit")));
            if (options.contains("--pool")) request.set_pool(options.at("--pool"));
            print(client.list_blob_chunks(request));
        } else if (command == "allocate" && args.size() >= 2 && args.size() <= 4) {
            data::AllocateChunksRequest request; request.set_name(args[0]); request.set_seq_id(number(args[1]));
            if (args.size() >= 3 && args[2] != "auto") request.set_start_cursor(number(args[2]));
            request.set_count(args.size() == 4 ? number32(args[3]) : 1);
            if (options.contains("--request-id")) request.set_request_id(options.at("--request-id"));
            if (options.contains("--pool")) request.set_pool(options.at("--pool"));
            print(client.allocate_chunks(request));
        } else if (command == "locate" && args.size() == 2) {
            data::LocateChunkRequest request; request.set_name(args[0]); request.set_chunk_id(args[1]); if (options.contains("--pool")) request.set_pool(options.at("--pool"));
            print(client.locate_chunk(request));
        } else throw std::invalid_argument("invalid command/arguments");
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n' << usage;
        return 1;
    }
}
