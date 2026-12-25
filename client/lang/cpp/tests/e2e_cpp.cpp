#include <arpa/inet.h>
#include <cassert>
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
    if (fd < 0) {
        std::fprintf(stderr, "socket() failed\n");
        std::exit(1);
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        std::fprintf(stderr, "bind() failed\n");
        ::close(fd);
        std::exit(1);
    }
    socklen_t len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) {
        std::fprintf(stderr, "getsockname() failed\n");
        ::close(fd);
        std::exit(1);
    }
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
            if (::access(p, X_OK) == 0) {
                return p;
            }
        }
    }
    for (const char* prefix : {"target/release/", "../../../target/release/"}) {
        std::string p = std::string(prefix) + name;
        if (::access(p.c_str(), X_OK) == 0) {
            return p;
        }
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
        argv.reserve(args.size() + 1);
        for (const auto& a : args) argv.push_back(const_cast<char*>(a.c_str()));
        argv.push_back(nullptr);
        ::execvp(argv[0], argv.data());
        _exit(127);
    }
    int status = 0;
    if (::waitpid(pid, &status, 0) < 0) return -1;
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    return -1;
}

struct ChildGuard {
    std::vector<pid_t> pids;
    fs::path tmpdir;

    static void stop_batch(const std::vector<pid_t>& batch) {
        for (pid_t pid : batch) {
            if (pid > 0) {
                ::kill(pid, SIGTERM);
            }
        }
        for (pid_t pid : batch) {
            if (pid > 0) {
                int status = 0;
                ::waitpid(pid, &status, 0);
            }
        }
    }

    void cleanup() {
        // Stop in reverse spawn order (lfsnode first, then snodes together, then cnode).
        if (!pids.empty()) {
            pid_t last = pids.back();
            pids.pop_back();
            stop_batch({last});
        }
        if (pids.size() > 1) {
            std::vector<pid_t> snodes(pids.begin() + 1, pids.end());
            pids.resize(1);
            stop_batch(snodes);
        }
        stop_batch(pids);
        pids.clear();
        if (!tmpdir.empty()) {
            std::error_code ec;
            fs::remove_all(tmpdir, ec);
            tmpdir.clear();
        }
    }

    ~ChildGuard() { cleanup(); }

    pid_t spawn(const std::vector<std::string>& args) {
        pid_t pid = ::fork();
        if (pid < 0) {
            std::fprintf(stderr, "fork() failed\n");
            cleanup();
            std::exit(1);
        }
        if (pid == 0) {
            std::vector<char*> argv;
            argv.reserve(args.size() + 1);
            for (const auto& a : args) argv.push_back(const_cast<char*>(a.c_str()));
            argv.push_back(nullptr);
            ::execvp(argv[0], argv.data());
            _exit(127);
        }
        pids.push_back(pid);
        return pid;
    }
};

ChildGuard* g_guard = nullptr;

void check_ok(bool cond, const char* msg, const morze::Error* err = nullptr) {
    if (!cond) {
        if (err) {
            std::fprintf(stderr, "FAIL: %s (code=%d, msg=%s)\n", msg, err->code, err->message.c_str());
        } else {
            std::fprintf(stderr, "FAIL: %s\n", msg);
        }
        if (g_guard != nullptr) {
            g_guard->cleanup();
        }
        std::exit(1);
    }
}

std::span<const uint8_t> as_bytes(const std::string& s) {
    return std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(s.data()), s.size());
}

} // namespace

int main() {
    // Verify GPU evict_ptr C++ wrappers fail cleanly on null handles without requiring CUDA.
    {
        morze::GpuSnodeClient gpu_sc;
        auto er1 = gpu_sc.evict_ptr(0x1000);
        check_ok(!er1.ok() && er1.error().code == MORZE_ERR_INVALID_ARG,
                 "GpuSnodeClient::evict_ptr on null handle returns MORZE_ERR_INVALID_ARG");

        morze::GpuFsClient gpu_fs;
        auto er2 = gpu_fs.evict_ptr(0x1000);
        check_ok(!er2.ok() && er2.error().code == MORZE_ERR_INVALID_ARG,
                 "GpuFsClient::evict_ptr on null handle returns MORZE_ERR_INVALID_ARG");
    }

    ChildGuard guard;
    g_guard = &guard;
    char tmpl[] = "/tmp/morze_cpp_e2e_XXXXXX";
    char* created = ::mkdtemp(tmpl);
    check_ok(created != nullptr, "mkdtemp");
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

    int rc = run_cmd({cnode_bin, "init", "--peers", "1=" + cnode_addr, "--out", anchor_path});
    check_ok(rc == 0, "cnode init");

    guard.spawn({
        cnode_bin, "serve",
        "--id", "1",
        "--anchor", anchor_path,
        "--data", cnode_data,
        "--bind", cnode_addr,
    });
    check_ok(wait_for_cnode_leader(ctl_bin, anchor_path), "cnode leader election");

    for (int i = 1; i <= 3; ++i) {
        std::string img_path = (guard.tmpdir / ("snode-" + std::to_string(i) + ".mzex")).string();
        rc = run_cmd({
            snode_fsck_bin, "format-extent", img_path,
            "--class", "nvme",
            "--shards", "4",
            "--unit-mib", "1",
            "--units", "32",
            "--meta-mib", "1",
        });
        check_ok(rc == 0, "snode-fsck format-extent");

        uint16_t sport = pick_free_udp_port();
        guard.spawn({
            snode_bin,
            "--device", img_path,
            "--lanes", "1",
            "--bind-ip", "127.0.0.1",
            "--port", std::to_string(sport),
            "--cnode-anchor", anchor_path,
            "--node-id", std::to_string(i),
            "--rack", "rack-" + std::to_string(i),
        });
    }

    guard.spawn({
        lfsnode_bin,
        "--id", "1",
        "--bind", lfs_addr,
        "--cnode-anchor", anchor_path,
    });

    // Wait for snodes & lfsnode to register with cnode.
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));

    rc = run_cmd({
        ctl_bin, "pool", "create",
        "--cnode-anchor", anchor_path,
        "--id", "1",
        "--name", "pool1",
        "--rep", "3/2",
        "--allowed", "3/2,3/3",
        "--pg-count", "16",
    });
    check_ok(rc == 0, "morze-ctl pool create");

    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    auto fs_res = morze::FsClient::open_anchor(anchor_path);
    check_ok(fs_res.ok(), "FsClient::open_anchor", fs_res.ok() ? nullptr : &fs_res.error());
    auto& fs = fs_res.value();

    // Retry init_root briefly while lfsnode finishes discovering pool/lease.
    bool inited = false;
    for (int attempt = 0; attempt < 20; ++attempt) {
        auto r = fs.init_root(1);
        if (r.ok() || r.error().code == MORZE_ERR_ALREADY_EXISTS) {
            inited = true;
            break;
        }
        std::fprintf(stderr, "init_root attempt %d: code=%d msg=%s\n",
                     attempt, r.error().code, r.error().message.c_str());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    check_ok(inited, "fs.init_root(1)");

    auto mkdir_res = fs.mkdir("/data");
    for (int attempt = 0; !mkdir_res.ok() && attempt < 20; ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        mkdir_res = fs.mkdir("/data");
    }
    check_ok(mkdir_res.ok(), "fs.mkdir(/data)", mkdir_res.ok() ? nullptr : &mkdir_res.error());

    auto create_res = fs.create("/data/log1.bin");
    check_ok(create_res.ok(), "fs.create(/data/log1.bin)", create_res.ok() ? nullptr : &create_res.error());

    // AppendHandle W=2 OnSeal
    {
        morze::AppendOpts opts{};
        opts.rep_n = 3;
        opts.rep_w = 2;
        opts.commit_mode = MORZE_COMMIT_ON_SEAL_OR_ROLLOVER;
        opts.max_chunk_bytes = 64 * 1024 * 1024;

        auto ah_res = fs.open_append("/data/log1.bin", opts);
        check_ok(ah_res.ok(), "fs.open_append(W=2 OnSeal)", ah_res.ok() ? nullptr : &ah_res.error());
        auto& ah = ah_res.value();

        std::string p1 = "hello ";
        std::string p2 = "morze ";
        auto a1 = ah.append(fs, as_bytes(p1));
        check_ok(a1.ok() && a1.value() == p1.size(), "append 1", a1.ok() ? nullptr : &a1.error());
        auto a2 = ah.append(fs, as_bytes(p2));
        check_ok(a2.ok() && a2.value() == p1.size() + p2.size(), "append 2");
        auto cl = ah.close(fs);
        check_ok(cl.ok() && cl.value() == p1.size() + p2.size(), "close W=2 OnSeal");
    }

    // AppendHandle W=3 PerFlush
    {
        auto c2 = fs.create("/data/log2.bin");
        check_ok(c2.ok(), "fs.create(/data/log2.bin)");

        morze::AppendOpts opts{};
        opts.rep_n = 3;
        opts.rep_w = 3;
        opts.commit_mode = MORZE_COMMIT_PER_FLUSH;
        opts.max_chunk_bytes = 64 * 1024 * 1024;

        auto ah_res = fs.open_append("/data/log2.bin", opts);
        check_ok(ah_res.ok(), "fs.open_append(W=3 PerFlush)");
        auto& ah = ah_res.value();

        std::string p3 = "durable-cpp";
        auto a3 = ah.append(fs, as_bytes(p3));
        check_ok(a3.ok() && a3.value() == p3.size(), "append W=3 PerFlush");
        auto cl = ah.close(fs);
        check_ok(cl.ok() && cl.value() == p3.size(), "close W=3 PerFlush");
    }

    // read_file & read_into
    auto rf = fs.read_file("/data/log1.bin");
    check_ok(rf.ok() && rf.value().to_string() == "hello morze ", "read_file(/data/log1.bin)");

    std::vector<uint8_t> small_buf(4);
    auto ri_small = fs.read_into("/data/log1.bin", small_buf);
    check_ok(!ri_small.ok() && ri_small.error().code == MORZE_ERR_INVALID_ARG,
             "read_into too-small buffer returns MORZE_ERR_INVALID_ARG");

    std::vector<uint8_t> buf(64);
    auto ri = fs.read_into("/data/log2.bin", buf);
    check_ok(ri.ok() && ri.value() == 11, "read_into(/data/log2.bin)");
    check_ok(std::string(reinterpret_cast<char*>(buf.data()), ri.value()) == "durable-cpp",
             "read_into content match");

    // stat, readdir_json, rename, unlink, rmdir, fsck
    auto st = fs.stat("/data/log1.bin");
    check_ok(st.ok() && st.value().size == 12 && st.value().kind == MORZE_KIND_FILE, "stat(/data/log1.bin)");

    auto rd = fs.readdir_json("/data");
    check_ok(rd.ok() && rd.value().to_string().find("log1.bin") != std::string::npos, "readdir_json(/data)");

    auto rn = fs.rename("/data/log1.bin", "/data/log1_renamed.bin");
    check_ok(rn.ok(), "rename");

    auto ul1 = fs.unlink("/data/log1_renamed.bin");
    check_ok(ul1.ok(), "unlink log1_renamed.bin");

    auto ul2 = fs.unlink("/data/log2.bin");
    check_ok(ul2.ok(), "unlink log2.bin");

    auto rm = fs.rmdir("/data");
    check_ok(rm.ok(), "rmdir /data");

    auto fsck = fs.fsck();
    check_ok(fsck.ok() && fsck.value().issue_count == 0, "fsck issue_count == 0");

    // Direct SnodeClient test: append + seal + get + post-seal MORZE_ERR_SEALED
    auto sc_res = morze::SnodeClient::open_anchor(anchor_path);
    check_ok(sc_res.ok(), "SnodeClient::open_anchor");
    auto& sc = sc_res.value();

    const uint32_t pool_id = 1;
    const uint64_t chunk_lo = 0x1122334455667788ULL;
    const uint64_t chunk_hi = 0x99AABBCCDDEEFF00ULL;

    std::string sdata = "raw-snode-cpp";
    auto sa = sc.append(pool_id, chunk_lo, chunk_hi, 0, as_bytes(sdata), 3, 2);
    check_ok(sa.ok() && sa.value() == sdata.size(), "snode.append", sa.ok() ? nullptr : &sa.error());

    auto ss = sc.seal(pool_id, chunk_lo, chunk_hi, 3, 2);
    check_ok(ss.ok() && ss.value() == sdata.size(), "snode.seal", ss.ok() ? nullptr : &ss.error());

    auto sg = sc.get(pool_id, chunk_lo, chunk_hi, 3, 2);
    check_ok(sg.ok() && sg.value().to_string() == sdata, "snode.get", sg.ok() ? nullptr : &sg.error());

    auto sa2 = sc.append(pool_id, chunk_lo, chunk_hi, sdata.size(), as_bytes(sdata), 3, 2);
    check_ok(!sa2.ok() && sa2.error().code == MORZE_ERR_SEALED,
             "post-seal append returns MORZE_ERR_SEALED");

    std::cout << "PASS: e2e_cpp (shards_checked=" << fsck.value().shards_checked
              << ", inodes_checked=" << fsck.value().inodes_checked
              << ", issue_count=" << fsck.value().issue_count << ")\n";
    g_guard = nullptr;
    return 0;
}
