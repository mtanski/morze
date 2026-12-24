#include <cstdint>
#include <cstdio>
#include <cstring>
#include <span>
#include <string>
#include <vector>

#include "morze.hpp"

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr, "usage: cpp_smoke <anchor_path>\n");
        return 2;
    }
    const std::string anchor = argv[1];
    const std::string dir = "/cpp_smoke";
    const std::string file = "/cpp_smoke/hello.bin";
    const std::string payload = "morze-cpp-smoke-payload";

    std::printf(
        "rdma_available=%d gpu_rdma_available=%d\n",
        morze::rdma_available() ? 1 : 0,
        morze::gpu_rdma_available() ? 1 : 0);

    auto fs_res = morze::FsClient::open_anchor(anchor);
    if (!fs_res) {
        std::fprintf(stderr, "open_anchor failed: %s\n", fs_res.error().message.c_str());
        return 1;
    }
    auto& fs = fs_res.value();

    // Ensure clean parent directory (ignore error if already exists).
    (void)fs.mkdir(dir);
    (void)fs.unlink(file);

    auto create_res = fs.create(file);
    if (!create_res) {
        std::fprintf(stderr, "create failed: %s\n", create_res.error().message.c_str());
        return 1;
    }

    std::span<const uint8_t> src(
        reinterpret_cast<const uint8_t*>(payload.data()), payload.size());
    auto write_res = fs.write_append(file, src);
    if (!write_res) {
        std::fprintf(stderr, "write_append failed: %s\n", write_res.error().message.c_str());
        return 1;
    }

    auto st_res = fs.stat(file);
    if (!st_res) {
        std::fprintf(stderr, "stat failed: %s\n", st_res.error().message.c_str());
        return 1;
    }
    if (st_res.value().size != payload.size()) {
        std::fprintf(
            stderr,
            "stat size mismatch: got=%llu want=%zu\n",
            static_cast<unsigned long long>(st_res.value().size),
            payload.size());
        return 1;
    }

    auto read_res = fs.read_file(file);
    if (!read_res) {
        std::fprintf(stderr, "read_file failed: %s\n", read_res.error().message.c_str());
        return 1;
    }
    if (read_res.value().string_view() != payload) {
        std::fprintf(stderr, "read_file payload mismatch\n");
        return 1;
    }

    auto unlink_res = fs.unlink(file);
    if (!unlink_res) {
        std::fprintf(stderr, "unlink failed: %s\n", unlink_res.error().message.c_str());
        return 1;
    }

    std::printf("cpp_smoke OK\n");
    return 0;
}
