#include <algorithm>
#include <arpa/inet.h>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <netinet/in.h>
#include <span>
#include <string>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "morze.hpp"

namespace fs = std::filesystem;

namespace {

uint16_t pick_free_udp_port() {
    int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) std::exit(1);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) std::exit(1);
    socklen_t len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) std::exit(1);
    uint16_t port = ntohs(addr.sin_port);
    ::close(fd);
    return port;
}

std::string find_bin(const char* name) {
    const char* env_key = nullptr;
    if (std::strcmp(name, "cnode") == 0) {
        env_key = "MORZE_CNODE_BIN";
    } else if (std::strcmp(name, "snode") == 0) {
        env_key = "MORZE_SNODE_BIN";
    } else if (std::strcmp(name, "snode-fsck") == 0) {
        env_key = "MORZE_SNODE_FSCK_BIN";
    } else if (std::strcmp(name, "lfsnode") == 0) {
        env_key = "MORZE_LFSNODE_BIN";
    } else if (std::strcmp(name, "morze-ctl") == 0) {
        env_key = "MORZE_CTL_BIN";
    }
    if (env_key != nullptr) {
        if (const char* p = std::getenv(env_key); p != nullptr && p[0] != '\0') {
            if (::access(p, X_OK) == 0) return p;
        }
    }
    for (const char* prefix : {"target/release/", "../../../target/release/"}) {
        std::string p = std::string(prefix) + name;
        if (::access(p.c_str(), X_OK) == 0) return p;
    }
    std::fprintf(stderr, "Could not find executable: %s\n", name);
    std::exit(1);
}

bool wait_for_cnode_leader(const std::string& ctl_bin, const std::string& anchor_path) {
    std::string cmd = ctl_bin + " status --cnode-anchor " + anchor_path + " --json 2>/dev/null";
    for (int attempt = 0; attempt < 200; ++attempt) {
        FILE* fp = ::popen(cmd.c_str(), "r");
        if (fp != nullptr) {
            std::string out;
            char buf[512];
            while (size_t n = std::fread(buf, 1, sizeof(buf), fp)) {
                out.append(buf, n);
            }
            int st = ::pclose(fp);
            if (st == 0 && out.find("\"leader_id\":") != std::string::npos &&
                out.find("\"leader_id\": 0") == std::string::npos &&
                out.find("\"leader_id\":0") == std::string::npos) {
                return true;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return false;
}

int run_cmd(const std::vector<std::string>& args) {
    pid_t pid = ::fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        std::vector<char*> argv;
        for (const auto& a : args) argv.push_back(const_cast<char*>(a.c_str()));
        argv.push_back(nullptr);
        ::execvp(argv[0], argv.data());
        _exit(127);
    }
    int status = 0;
    if (::waitpid(pid, &status, 0) < 0) return -1;
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

struct ChildGuard {
    std::vector<pid_t> pids;
    fs::path tmpdir;

    ~ChildGuard() {
        for (pid_t pid : pids) {
            if (pid > 0) ::kill(pid, SIGTERM);
        }
        for (pid_t pid : pids) {
            if (pid > 0) {
                int status = 0;
                ::waitpid(pid, &status, 0);
            }
        }
        if (!tmpdir.empty()) {
            std::error_code ec;
            fs::remove_all(tmpdir, ec);
        }
    }

    void spawn(const std::vector<std::string>& args) {
        pid_t pid = ::fork();
        if (pid < 0) std::exit(1);
        if (pid == 0) {
            std::vector<char*> argv;
            for (const auto& a : args) argv.push_back(const_cast<char*>(a.c_str()));
            argv.push_back(nullptr);
            ::execvp(argv[0], argv.data());
            _exit(127);
        }
        pids.push_back(pid);
    }
};

double percentile_ms(std::vector<double>& samples_ms, double p) {
    if (samples_ms.empty()) return 0.0;
    std::sort(samples_ms.begin(), samples_ms.end());
    size_t idx = static_cast<size_t>(p * static_cast<double>(samples_ms.size() - 1));
    return samples_ms[idx];
}

void run_bench(
    morze::FsClient& fs,
    const std::string& label,
    const std::string& path,
    uint8_t rep_w,
    uint8_t commit_mode,
    size_t ops,
    size_t payload_bytes
) {
    auto cr = fs.create(path);
    if (!cr.ok()) {
        std::fprintf(stderr, "create failed for %s: %s\n", path.c_str(), cr.error().message.c_str());
        std::exit(1);
    }

    morze::AppendOpts opts{};
    opts.rep_n = 3;
    opts.rep_w = rep_w;
    opts.commit_mode = commit_mode;
    opts.max_chunk_bytes = 64 * 1024 * 1024;

    auto ah_res = fs.open_append(path, opts);
    if (!ah_res.ok()) {
        std::fprintf(stderr, "open_append failed for %s: %s\n", path.c_str(), ah_res.error().message.c_str());
        std::exit(1);
    }
    auto& ah = ah_res.value();

    std::vector<uint8_t> payload(payload_bytes, 0xAB);
    std::vector<double> lats_ms;
    lats_ms.reserve(ops);

    auto t_start = std::chrono::steady_clock::now();
    for (size_t i = 0; i < ops; ++i) {
        auto op_start = std::chrono::steady_clock::now();
        auto r = ah.append(fs, payload);
        auto op_end = std::chrono::steady_clock::now();
        if (!r.ok()) {
            std::fprintf(stderr, "append failed on %s op %zu: %s\n", label.c_str(), i, r.error().message.c_str());
            std::exit(1);
        }
        double ms = std::chrono::duration<double, std::milli>(op_end - op_start).count();
        lats_ms.push_back(ms);
    }
    auto cl = ah.close(fs);
    if (!cl.ok()) {
        std::fprintf(stderr, "close failed for %s: %s\n", label.c_str(), cl.error().message.c_str());
        std::exit(1);
    }
    auto t_end = std::chrono::steady_clock::now();

    double total_s = std::chrono::duration<double>(t_end - t_start).count();
    double ops_s = static_cast<double>(ops) / total_s;
    double p50 = percentile_ms(lats_ms, 0.50);
    double p99 = percentile_ms(lats_ms, 0.99);

    std::printf("%-24s %6zu %12.1f %10.3f %10.3f\n", label.c_str(), ops, ops_s, p50, p99);
}

} // namespace

int main() {
    ChildGuard guard;
    char tmpl[] = "/tmp/morze_cpp_bench_XXXXXX";
    char* created = ::mkdtemp(tmpl);
    if (!created) std::exit(1);
    guard.tmpdir = created;

    const std::string cnode_bin = find_bin("cnode");
    const std::string snode_bin = find_bin("snode");
    const std::string snode_fsck_bin = find_bin("snode-fsck");
    const std::string lfsnode_bin = find_bin("lfsnode");
    const std::string ctl_bin = find_bin("morze-ctl");

    uint16_t cnode_port = pick_free_udp_port();
    uint16_t lfs_port = pick_free_udp_port();
    std::string cnode_addr = "127.0.0.1:" + std::to_string(cnode_port);
    std::string lfs_addr = "127.0.0.1:" + std::to_string(lfs_port);
    std::string anchor_path = (guard.tmpdir / "anchor.json").string();
    std::string cnode_data = (guard.tmpdir / "cnode.redb").string();

    if (run_cmd({cnode_bin, "init", "--peers", "1=" + cnode_addr, "--out", anchor_path}) != 0) std::exit(1);

    guard.spawn({cnode_bin, "serve", "--id", "1", "--anchor", anchor_path, "--data", cnode_data, "--bind", cnode_addr});
    if (!wait_for_cnode_leader(ctl_bin, anchor_path)) std::exit(1);

    for (int i = 1; i <= 3; ++i) {
        std::string img_path = (guard.tmpdir / ("snode-" + std::to_string(i) + ".mzex")).string();
        if (run_cmd({
                snode_fsck_bin, "format-extent", img_path,
                "--class", "nvme",
                "--shards", "4",
                "--unit-mib", "1",
                "--units", "32",
                "--meta-mib", "1",
            }) != 0) {
            std::exit(1);
        }
        uint16_t sport = pick_free_udp_port();
        guard.spawn({
            snode_bin, "--device", img_path, "--lanes", "1", "--bind-ip", "127.0.0.1",
            "--port", std::to_string(sport), "--cnode-anchor", anchor_path,
            "--node-id", std::to_string(i), "--rack", "rack-" + std::to_string(i),
        });
    }
    guard.spawn({lfsnode_bin, "--id", "1", "--bind", lfs_addr, "--cnode-anchor", anchor_path});
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));

    if (run_cmd({ctl_bin, "pool", "create", "--cnode-anchor", anchor_path, "--id", "1", "--name", "pool1", "--rep", "3/2", "--allowed", "3/2,3/3", "--pg-count", "16"}) != 0) {
        std::exit(1);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    auto fs_res = morze::FsClient::open_anchor(anchor_path);
    if (!fs_res.ok()) std::exit(1);
    auto& fs = fs_res.value();

    bool inited = false;
    for (int attempt = 0; attempt < 20; ++attempt) {
        auto r = fs.init_root(1);
        if (r.ok() || r.error().code == MORZE_ERR_ALREADY_EXISTS) {
            inited = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    if (!inited) std::exit(1);

    std::printf("%-24s %6s %12s %10s %10s\n", "benchmark", "ops", "ops/s", "p50_ms", "p99_ms");
    std::printf("------------------------------------------------------------------\n");

    const size_t payload_bytes = 4096;
    run_bench(fs, "W=2 OnSeal (sync)", "/bench_w2_onseal_100", 2, MORZE_COMMIT_ON_SEAL_OR_ROLLOVER, 100, payload_bytes);
    run_bench(fs, "W=3 OnSeal (sync)", "/bench_w3_onseal_100", 3, MORZE_COMMIT_ON_SEAL_OR_ROLLOVER, 100, payload_bytes);
    run_bench(fs, "W=2 PerFlush (sync)", "/bench_w2_perflush_100", 2, MORZE_COMMIT_PER_FLUSH, 100, payload_bytes);
    run_bench(fs, "W=2 OnSeal (1000)", "/bench_w2_onseal_1000", 2, MORZE_COMMIT_ON_SEAL_OR_ROLLOVER, 1000, payload_bytes);
    run_bench(fs, "W=3 OnSeal (1000)", "/bench_w3_onseal_1000", 3, MORZE_COMMIT_ON_SEAL_OR_ROLLOVER, 1000, payload_bytes);
    run_bench(fs, "W=2 PerFlush (1000)", "/bench_w2_perflush_1000", 2, MORZE_COMMIT_PER_FLUSH, 1000, payload_bytes);

    return 0;
}
