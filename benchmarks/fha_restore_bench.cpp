// Same decoder, two input modes: a preloaded image versus a 64 KiB stream.
// Run each restore mode in a fresh process so peak RSS excludes image creation.
#include "fha/fha_fsm.hpp"
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sys/resource.h>

using namespace chunkstore::fha;
int main(int argc, char** argv) try {
    if (argc < 4) throw std::invalid_argument("create FILE KEYS VALUE_BYTES | restore FILE stream|buffered");
    const std::string mode(argv[1]); const std::filesystem::path path(argv[2]);
    if (mode == "create") {
        if (argc != 5) throw std::invalid_argument("create requires KEYS VALUE_BYTES");
        const auto keys = std::stoull(argv[3]), bytes = std::stoull(argv[4]);
        if (!keys || keys > 1000000 || !bytes || bytes > 1024 * 1024 || keys * bytes > 1024ULL * 1024 * 1024)
            throw std::invalid_argument("benchmark image must be 1 byte..1 GiB, values <=1 MiB");
        KvFsm fsm;
        for (std::uint64_t i = 0; i < keys; ++i) fsm.apply(i + 1, encode_set("key/" + std::to_string(i), std::string(bytes, 'v')));
        std::ofstream file(path, std::ios::binary); file.exceptions(std::ios::failbit | std::ios::badbit);
        fsm.snapshot_to([&](std::string_view part) { file.write(part.data(), part.size()); });
        file.close(); return 0;
    }
    const std::string input_mode(argv[3]);
    if (argc != 4 || mode != "restore" || (input_mode != "stream" && input_mode != "buffered"))
        throw std::invalid_argument("restore requires stream or buffered");
    const auto bytes = std::filesystem::file_size(path);
    if (bytes < 28 || bytes > 2ULL * 1024 * 1024 * 1024) throw std::invalid_argument("invalid benchmark image size");
    std::ifstream file(path, std::ios::binary); file.exceptions(std::ios::badbit);
    std::array<char, 24> header{}; file.read(header.data(), header.size());
    if (file.gcount() != 24 || std::string_view(header.data(), 4) != "FKV1") throw Corrupt("invalid benchmark snapshot header");
    const auto integer = [&](unsigned offset) { std::uint64_t value = 0; for (unsigned i = 0; i < 8; ++i) value = (value << 8) | static_cast<unsigned char>(header[offset + i]); return value; };
    const auto lsn = integer(4), keys = integer(12); file.seekg(0);
    KvFsm restored; const auto begin = std::chrono::steady_clock::now();
    if (input_mode == "buffered") {
        std::string image(bytes, '\0'); file.read(image.data(), image.size());
        if (static_cast<std::uint64_t>(file.gcount()) != bytes) throw Corrupt("short benchmark image");
        restored.restore(lsn, image);
    } else {
        restored.restore_from(lsn, bytes, [&](const SnapshotSink& sink) {
            std::array<char, 64 * 1024> block;
            while (file) { file.read(block.data(), block.size()); const auto n = file.gcount(); if (n) sink({block.data(), static_cast<std::size_t>(n)}); }
        });
    }
    const auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
    if (restored.size() != keys || restored.last_applied() != lsn) throw Corrupt("restore result mismatch");
    rusage usage{}; if (getrusage(RUSAGE_SELF, &usage)) throw std::runtime_error("getrusage failed");
    std::cout << "{\"mode\":\"" << input_mode << "\",\"snapshot_bytes\":" << bytes << ",\"keys\":" << keys
              << ",\"restore_ms\":" << seconds * 1000 << ",\"peak_rss_kib\":" << usage.ru_maxrss << "}\n";
} catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
