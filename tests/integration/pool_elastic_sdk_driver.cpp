#include "sdk/fmeta_distributed_client.hpp"

#include <iostream>
#include <string>
#include <vector>

using namespace chunkstore::meta;

int main(int argc, char** argv) {
    if (argc < 5) {
        std::cerr << "usage: pool_elastic_sdk_driver FMASTER_EP POOL OP START COUNT [VAL_BYTES]\n";
        return 2;
    }
    try {
        const std::string master_ep = argv[1];
        const std::string pool = argv[2];
        const std::string op = argv[3];
        const int start = std::stoi(argv[4]);
        const int count = std::stoi(argv[5]);
        const int val_bytes = (argc > 6) ? std::stoi(argv[6]) : 512;

        DistributedClient client(master_ep, pool, 2000, 10000);
        auto make_key = [](int i) { return "ek/item-" + std::to_string(10000 + i); };
        auto make_val = [&](int i) {
            std::string v = "val-" + std::to_string(i) + ":";
            if (static_cast<int>(v.size()) < val_bytes) v.append(val_bytes - v.size(), 'E');
            return v;
        };

        if (op == "put") {
            for (int i = start; i < start + count; ++i) {
                client.Put(make_key(i), make_val(i));
            }
            std::cout << "PUT_OK " << count << "\n";
        } else if (op == "verify") {
            client.Refresh();
            for (int i = start; i < start + count; ++i) {
                auto got = client.Get(make_key(i));
                if (!got || *got != make_val(i)) {
                    std::cerr << "VERIFY_FAIL key=" << make_key(i)
                              << " found=" << (got ? "true" : "false") << "\n";
                    return 1;
                }
            }
            std::cout << "VERIFY_OK " << count << " shards=" << client.Shards().size() << "\n";
        } else if (op == "delete") {
            for (int i = start; i < start + count; ++i) {
                client.Delete(make_key(i));
            }
            std::cout << "DELETE_OK " << count << "\n";
        } else {
            std::cerr << "unknown op: " << op << "\n";
            return 2;
        }
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "ERROR: " << e.what() << "\n";
        return 1;
    }
}
