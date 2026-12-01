#include "sdk/fmeta_distributed_client.hpp"
#include <google/protobuf/util/json_util.h>
#include <charconv>
#include <iostream>

namespace {
std::uint32_t number(std::string_view s) {
    std::uint32_t n; const auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), n);
    if (ec != std::errc{} || end != s.data() + s.size()) throw std::invalid_argument("invalid integer");
    return n;
}
void json(const google::protobuf::Message& value) {
    google::protobuf::util::JsonPrintOptions options; options.always_print_primitive_fields = true; options.preserve_proto_field_names = true;
    std::string text; if (!google::protobuf::util::MessageToJsonString(value, &text, options).ok()) throw std::runtime_error("JSON encoding failed"); std::cout << text << '\n';
}
}
int main(int argc, char** argv) {
    try {
        if (argc < 4) throw std::invalid_argument("master, space and command required");
        chunkstore::meta::DistributedClient client(argv[1], argv[2]); const std::string_view command = argv[3];
        if (command == "put" && (argc == 6 || argc == 7)) std::cout << client.Put(argv[4], argv[5], argc == 7 ? argv[6] : "") << '\n';
        else if (command == "delete" && (argc == 5 || argc == 6)) std::cout << client.Delete(argv[4], argc == 6 ? argv[5] : "") << '\n';
        else if (command == "get" && argc == 5) {
            auto value = client.Get(argv[4]); if (!value) { std::cerr << "key not found\n"; return 2; }
            std::cout.write(value->data(), value->size());
        } else if (command == "scan" && argc >= 5 && argc <= 7) json(client.Scan(number(argv[4]), argc >= 6 ? argv[5] : "",
            argc == 7 ? std::optional<std::string_view>(argv[6]) : std::nullopt));
        else if (command == "route" && argc == 5) std::cout << client.ShardFor(argv[4]) << '\n';
        else if (command == "shards" && argc == 4) { for (auto id : client.Shards()) std::cout << id << '\n'; }
        else if (command == "blob-create" && argc >= 5 && argc <= 7) json(client.create_blob(argv[4], argc >= 6 ? number(argv[5]) : 1, argc == 7 ? argv[6] : ""));
        else if (command == "blob-get" && argc == 5) json(client.get_blob(std::string_view(argv[4])));
        else throw std::invalid_argument("invalid command or arguments");
    } catch (const std::exception& e) {
        std::cerr << e.what() << "\nusage: fkv_cli MASTER SPACE put KEY VALUE [REQUEST_ID] | get KEY | delete KEY [REQUEST_ID] | scan SHARD [PREFIX [AFTER]] | route KEY | shards | blob-create NAME [COUNT [REQUEST_ID]] | blob-get NAME\n";
        return 1;
    }
}
