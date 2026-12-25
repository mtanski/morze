#ifndef MORZE_HPP
#define MORZE_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#include "morze.h"

namespace morze {

struct Error {
    int32_t code = MORZE_ERR_INTERNAL;
    std::string message;

    bool operator==(const Error& other) const noexcept {
        return code == other.code && message == other.message;
    }
};

namespace detail {
inline Error last_error(int32_t code) {
    const char* msg = morze_last_error();
    return Error{code, msg ? std::string(msg) : std::string()};
}
} // namespace detail

template <typename T>
class Result {
public:
    Result(T value) : storage_(std::move(value)) {}
    Result(Error error) : storage_(std::move(error)) {}

    bool ok() const noexcept { return std::holds_alternative<T>(storage_); }
    explicit operator bool() const noexcept { return ok(); }

    T& value() & { return std::get<T>(storage_); }
    const T& value() const& { return std::get<T>(storage_); }
    T&& value() && { return std::get<T>(std::move(storage_)); }

    const Error& error() const& { return std::get<Error>(storage_); }
    Error& error() & { return std::get<Error>(storage_); }

    template <typename U>
    T value_or(U&& default_value) const& {
        return ok() ? std::get<T>(storage_) : static_cast<T>(std::forward<U>(default_value));
    }

private:
    std::variant<T, Error> storage_;
};

template <>
class Result<void> {
public:
    Result() : error_() {}
    Result(Error error) : has_error_(true), error_(std::move(error)) {}

    static Result ok_result() { return Result(); }

    bool ok() const noexcept { return !has_error_; }
    explicit operator bool() const noexcept { return ok(); }

    const Error& error() const& noexcept { return error_; }
    Error& error() & noexcept { return error_; }

private:
    bool has_error_ = false;
    Error error_{0, {}};
};

class Bytes {
public:
    Bytes() noexcept : raw_{nullptr, 0, 0} {}
    explicit Bytes(MorzeBytes raw) noexcept : raw_(raw) {}

    Bytes(const Bytes&) = delete;
    Bytes& operator=(const Bytes&) = delete;

    Bytes(Bytes&& other) noexcept : raw_(other.raw_) {
        other.raw_ = MorzeBytes{nullptr, 0, 0};
    }

    Bytes& operator=(Bytes&& other) noexcept {
        if (this != &other) {
            reset();
            raw_ = other.raw_;
            other.raw_ = MorzeBytes{nullptr, 0, 0};
        }
        return *this;
    }

    ~Bytes() noexcept { reset(); }

    void reset() noexcept {
        if (raw_.ptr != nullptr || raw_.cap != 0) {
            morze_bytes_free(raw_);
            raw_ = MorzeBytes{nullptr, 0, 0};
        }
    }

    const uint8_t* data() const noexcept { return raw_.ptr; }
    size_t size() const noexcept { return raw_.len; }
    bool empty() const noexcept { return raw_.len == 0; }

    std::span<const uint8_t> span() const noexcept {
        return std::span<const uint8_t>(raw_.ptr, raw_.len);
    }

    std::string_view string_view() const noexcept {
        if (raw_.ptr == nullptr || raw_.len == 0) {
            return {};
        }
        return std::string_view(reinterpret_cast<const char*>(raw_.ptr), raw_.len);
    }

    std::string to_string() const {
        return std::string(string_view());
    }

private:
    MorzeBytes raw_;
};

using Stat = MorzeStat;
using AppendOpts = MorzeAppendOpts;
using FsckReport = MorzeFsckReport;

enum class GpuRdmaMode : uint8_t {
    Strict = MORZE_GPU_RDMA_STRICT,
    AllowHostStaging = MORZE_GPU_RDMA_ALLOW_HOST_STAGING,
};

inline bool rdma_available() noexcept {
    return morze_rdma_available() != 0;
}

inline bool gpu_rdma_available() noexcept {
    return morze_gpu_rdma_available() != 0;
}

class AppendHandle;
class ReadHandle;

class FsClient {
public:
    FsClient() noexcept : ptr_(nullptr) {}
    explicit FsClient(MorzeFsClient* ptr) noexcept : ptr_(ptr) {}

    FsClient(const FsClient&) = delete;
    FsClient& operator=(const FsClient&) = delete;

    FsClient(FsClient&& other) noexcept : ptr_(other.ptr_) {
        other.ptr_ = nullptr;
    }

    FsClient& operator=(FsClient&& other) noexcept {
        if (this != &other) {
            close();
            ptr_ = other.ptr_;
            other.ptr_ = nullptr;
        }
        return *this;
    }

    ~FsClient() noexcept { close(); }

    void close() noexcept {
        if (ptr_ != nullptr) {
            morze_fs_close(ptr_);
            ptr_ = nullptr;
        }
    }

    MorzeFsClient* raw() const noexcept { return ptr_; }
    explicit operator bool() const noexcept { return ptr_ != nullptr; }

    static Result<FsClient> open_anchor(const std::string& anchor_path) {
        MorzeFsClient* ptr = morze_fs_open_anchor(anchor_path.c_str());
        if (!ptr) {
            return detail::last_error(MORZE_ERR_IO);
        }
        return FsClient(ptr);
    }

    static Result<FsClient> open_peers(const std::string& peers_csv) {
        MorzeFsClient* ptr = morze_fs_open_peers(peers_csv.c_str());
        if (!ptr) {
            return detail::last_error(MORZE_ERR_IO);
        }
        return FsClient(ptr);
    }

    Result<void> init_root(uint32_t meta_pool_id) {
        int32_t rc = morze_fs_init_root(ptr_, meta_pool_id);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<uint64_t> mkdir(const std::string& path) {
        uint64_t inode = 0;
        int32_t rc = morze_fs_mkdir(ptr_, path.c_str(), &inode);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return inode;
    }

    Result<uint64_t> create(const std::string& path) {
        uint64_t inode = 0;
        int32_t rc = morze_fs_create(ptr_, path.c_str(), &inode);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return inode;
    }

    Result<void> unlink(const std::string& path) {
        int32_t rc = morze_fs_unlink(ptr_, path.c_str());
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> rmdir(const std::string& path) {
        int32_t rc = morze_fs_rmdir(ptr_, path.c_str());
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> rename(const std::string& src, const std::string& dst) {
        int32_t rc = morze_fs_rename(ptr_, src.c_str(), dst.c_str());
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<Stat> stat(const std::string& path) {
        Stat st{};
        int32_t rc = morze_fs_stat(ptr_, path.c_str(), &st);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return st;
    }

    Result<Bytes> readdir_json(const std::string& path) {
        MorzeBytes out{nullptr, 0, 0};
        int32_t rc = morze_fs_readdir_json(ptr_, path.c_str(), &out);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Bytes(out);
    }

    Result<uint64_t> write_append(const std::string& path, std::span<const uint8_t> data) {
        uint64_t size = 0;
        int32_t rc = morze_fs_write_append(ptr_, path.c_str(), data.data(), data.size(), &size);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return size;
    }

    Result<Bytes> read_file(const std::string& path) {
        MorzeBytes out{nullptr, 0, 0};
        int32_t rc = morze_fs_read_file(ptr_, path.c_str(), &out);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Bytes(out);
    }

    Result<size_t> read_into(const std::string& path, std::span<uint8_t> dst) {
        size_t out_len = 0;
        int32_t rc = morze_fs_read_into(ptr_, path.c_str(), dst.data(), dst.size(), &out_len);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_len;
    }

    Result<size_t> read_range(
        const std::string& path,
        uint64_t offset,
        std::span<uint8_t> dst
    ) {
        size_t out_read = 0;
        int32_t rc = morze_fs_read_range(
            ptr_, path.c_str(), offset, dst.data(), dst.size(), &out_read);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_read;
    }

    Result<uint64_t> lock_file(
        const std::string& path,
        uint64_t owner_id,
        uint64_t ttl_ms
    ) {
        uint64_t epoch = 0;
        int32_t rc = morze_fs_lock_file(ptr_, path.c_str(), owner_id, ttl_ms, &epoch);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return epoch;
    }

    Result<void> unlock_file(const std::string& path, uint64_t owner_id, uint64_t lease_epoch) {
        int32_t rc = morze_fs_unlock_file(ptr_, path.c_str(), owner_id, lease_epoch);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> seal_file(const std::string& path) {
        int32_t rc = morze_fs_seal_file(ptr_, path.c_str());
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<uint64_t> reconcile_open_tail(const std::string& path) {
        uint64_t size = 0;
        int32_t rc = morze_fs_reconcile_open_tail(ptr_, path.c_str(), &size);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return size;
    }

    Result<FsckReport> fsck() {
        FsckReport report{};
        int32_t rc = morze_fs_fsck(ptr_, &report);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return report;
    }

    Result<void> enable_rdma(
        const std::string& dev_name,
        int gid_index = -1,
        size_t threshold_bytes = 65536
    ) {
        int32_t rc = morze_fs_enable_rdma(
            ptr_, dev_name.c_str(), static_cast<int32_t>(gid_index), threshold_bytes);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    inline Result<AppendHandle> open_append(const std::string& path, AppendOpts opts);
    inline Result<ReadHandle> open_read(const std::string& path);

private:
    MorzeFsClient* ptr_;
};

class AppendHandle {
public:
    AppendHandle() noexcept : ptr_(nullptr) {}
    explicit AppendHandle(MorzeAppendHandle* ptr) noexcept : ptr_(ptr) {}

    AppendHandle(const AppendHandle&) = delete;
    AppendHandle& operator=(const AppendHandle&) = delete;

    AppendHandle(AppendHandle&& other) noexcept : ptr_(other.ptr_) {
        other.ptr_ = nullptr;
    }

    AppendHandle& operator=(AppendHandle&& other) noexcept {
        if (this != &other) {
            release();
            ptr_ = other.ptr_;
            other.ptr_ = nullptr;
        }
        return *this;
    }

    ~AppendHandle() noexcept { release(); }

    void release() noexcept {
        if (ptr_ != nullptr) {
            morze_append_free(ptr_);
            ptr_ = nullptr;
        }
    }

    explicit operator bool() const noexcept { return ptr_ != nullptr; }

    Result<uint64_t> append(FsClient& fs, std::span<const uint8_t> data) {
        uint64_t out_offset = 0;
        int32_t rc = morze_append_write(ptr_, fs.raw(), data.data(), data.size(), &out_offset);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_offset;
    }

    Result<uint64_t> flush_meta(FsClient& fs) {
        uint64_t out_offset = 0;
        int32_t rc = morze_append_flush_meta(ptr_, fs.raw(), &out_offset);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_offset;
    }

    Result<uint64_t> close(FsClient& fs) {
        uint64_t out_offset = 0;
        int32_t rc = morze_append_close(ptr_, fs.raw(), &out_offset);
        // morze_append_close always takes ownership of and frees ptr_, even on error.
        ptr_ = nullptr;
        if (rc == MORZE_OK) {
            return out_offset;
        }
        return detail::last_error(rc);
    }

private:
    MorzeAppendHandle* ptr_;
};

inline Result<AppendHandle> FsClient::open_append(const std::string& path, AppendOpts opts) {
    MorzeAppendHandle* h = morze_append_open(ptr_, path.c_str(), opts);
    if (!h) {
        return detail::last_error(MORZE_ERR_IO);
    }
    return AppendHandle(h);
}

class ReadHandle {
public:
    ReadHandle() noexcept : ptr_(nullptr) {}
    explicit ReadHandle(MorzeReadHandle* ptr) noexcept : ptr_(ptr) {}

    ReadHandle(const ReadHandle&) = delete;
    ReadHandle& operator=(const ReadHandle&) = delete;

    ReadHandle(ReadHandle&& other) noexcept : ptr_(other.ptr_) {
        other.ptr_ = nullptr;
    }

    ReadHandle& operator=(ReadHandle&& other) noexcept {
        if (this != &other) {
            close();
            ptr_ = other.ptr_;
            other.ptr_ = nullptr;
        }
        return *this;
    }

    ~ReadHandle() noexcept { close(); }

    void close() noexcept {
        if (ptr_ != nullptr) {
            morze_read_close(ptr_);
            ptr_ = nullptr;
        }
    }

    explicit operator bool() const noexcept { return ptr_ != nullptr; }

    uint64_t size() const noexcept {
        return ptr_ ? morze_read_size(ptr_) : 0;
    }

    Result<size_t> read_at(FsClient& fs, uint64_t offset, std::span<uint8_t> dst) const {
        size_t out_read = 0;
        int32_t rc = morze_read_at(ptr_, fs.raw(), offset, dst.data(), dst.size(), &out_read);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_read;
    }

private:
    MorzeReadHandle* ptr_;
};

inline Result<ReadHandle> FsClient::open_read(const std::string& path) {
    MorzeReadHandle* h = morze_read_open(ptr_, path.c_str());
    if (!h) {
        return detail::last_error(MORZE_ERR_IO);
    }
    return ReadHandle(h);
}

class FsPool {
public:
    FsPool() noexcept : ptr_(nullptr) {}
    explicit FsPool(MorzeFsPool* ptr) noexcept : ptr_(ptr) {}

    FsPool(const FsPool&) = delete;
    FsPool& operator=(const FsPool&) = delete;

    FsPool(FsPool&& other) noexcept : ptr_(other.ptr_) {
        other.ptr_ = nullptr;
    }

    FsPool& operator=(FsPool&& other) noexcept {
        if (this != &other) {
            close();
            ptr_ = other.ptr_;
            other.ptr_ = nullptr;
        }
        return *this;
    }

    ~FsPool() noexcept { close(); }

    void close() noexcept {
        if (ptr_ != nullptr) {
            morze_pool_close(ptr_);
            ptr_ = nullptr;
        }
    }

    MorzeFsPool* raw() const noexcept { return ptr_; }
    explicit operator bool() const noexcept { return ptr_ != nullptr; }

    static Result<FsPool> open(const std::string& anchor_path, size_t max_clients) {
        MorzeFsPool* ptr = nullptr;
        int32_t rc = morze_pool_open(anchor_path.c_str(), max_clients, &ptr);
        if (rc != MORZE_OK || !ptr) {
            return detail::last_error(rc != MORZE_OK ? rc : MORZE_ERR_IO);
        }
        return FsPool(ptr);
    }

    Result<size_t> read_range(
        const std::string& path,
        uint64_t offset,
        std::span<uint8_t> dst
    ) const {
        size_t out_read = 0;
        int32_t rc = morze_pool_read_range(
            ptr_, path.c_str(), offset, dst.data(), dst.size(), &out_read);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_read;
    }

    Result<void> put_file(const std::string& path, std::span<const uint8_t> data) const {
        int32_t rc = morze_pool_put_file(ptr_, path.c_str(), data.data(), data.size());
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> put_file_ec(
        const std::string& path,
        std::span<const uint8_t> data,
        uint8_t k,
        uint8_t m,
        uint32_t stripe_unit
    ) const {
        int32_t rc = morze_pool_put_file_ec(
            ptr_, path.c_str(), data.data(), data.size(), k, m, stripe_unit);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> put_file_ulrc(
        const std::string& path,
        std::span<const uint8_t> data,
        uint8_t k,
        uint8_t l,
        uint8_t g,
        uint32_t stripe_unit
    ) const {
        int32_t rc = morze_pool_put_file_ulrc(
            ptr_, path.c_str(), data.data(), data.size(), k, l, g, stripe_unit);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> mkdir_p(const std::string& path) const {
        int32_t rc = morze_pool_mkdir_p(ptr_, path.c_str());
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> unlink(const std::string& path) const {
        int32_t rc = morze_pool_unlink(ptr_, path.c_str());
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> rename(const std::string& src, const std::string& dst) const {
        int32_t rc = morze_pool_rename(ptr_, src.c_str(), dst.c_str());
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<Stat> stat(const std::string& path) const {
        Stat st{};
        int32_t rc = morze_pool_stat(ptr_, path.c_str(), &st);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return st;
    }

    Result<Bytes> readdir(const std::string& path) const {
        MorzeBytes out{nullptr, 0, 0};
        int32_t rc = morze_pool_readdir(ptr_, path.c_str(), &out);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Bytes(out);
    }

    Result<void> reencode_file(
        const std::string& path,
        uint8_t k,
        uint8_t m,
        uint32_t stripe_unit
    ) const {
        int32_t rc = morze_pool_reencode_file(ptr_, path.c_str(), k, m, stripe_unit);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> reencode_file_ulrc(
        const std::string& path,
        uint8_t k,
        uint8_t l,
        uint8_t g,
        uint32_t stripe_unit
    ) const {
        int32_t rc = morze_pool_reencode_file_ulrc(ptr_, path.c_str(), k, l, g, stripe_unit);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

private:
    MorzeFsPool* ptr_;
};

class SnodeClient {
public:
    SnodeClient() noexcept : ptr_(nullptr) {}
    explicit SnodeClient(MorzeSnodeClient* ptr) noexcept : ptr_(ptr) {}

    SnodeClient(const SnodeClient&) = delete;
    SnodeClient& operator=(const SnodeClient&) = delete;

    SnodeClient(SnodeClient&& other) noexcept : ptr_(other.ptr_) {
        other.ptr_ = nullptr;
    }

    SnodeClient& operator=(SnodeClient&& other) noexcept {
        if (this != &other) {
            close();
            ptr_ = other.ptr_;
            other.ptr_ = nullptr;
        }
        return *this;
    }

    ~SnodeClient() noexcept { close(); }

    void close() noexcept {
        if (ptr_ != nullptr) {
            morze_snode_close(ptr_);
            ptr_ = nullptr;
        }
    }

    explicit operator bool() const noexcept { return ptr_ != nullptr; }

    static Result<SnodeClient> open_anchor(const std::string& anchor_path) {
        MorzeSnodeClient* ptr = morze_snode_open_anchor(anchor_path.c_str());
        if (!ptr) {
            return detail::last_error(MORZE_ERR_IO);
        }
        return SnodeClient(ptr);
    }

    Result<void> put(
        uint32_t pool_id,
        uint64_t chunk_lo,
        uint64_t chunk_hi,
        std::span<const uint8_t> data,
        uint8_t rep_n,
        uint8_t rep_w
    ) {
        int32_t rc = morze_snode_put(
            ptr_, pool_id, chunk_lo, chunk_hi, data.data(), data.size(), rep_n, rep_w);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<Bytes> get(
        uint32_t pool_id,
        uint64_t chunk_lo,
        uint64_t chunk_hi,
        uint8_t rep_n,
        uint8_t rep_w
    ) {
        MorzeBytes out{nullptr, 0, 0};
        int32_t rc = morze_snode_get(ptr_, pool_id, chunk_lo, chunk_hi, rep_n, rep_w, &out);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Bytes(out);
    }

    Result<uint64_t> append(
        uint32_t pool_id,
        uint64_t chunk_lo,
        uint64_t chunk_hi,
        uint64_t offset,
        std::span<const uint8_t> data,
        uint8_t rep_n,
        uint8_t rep_w
    ) {
        uint64_t out_len = 0;
        int32_t rc = morze_snode_append(
            ptr_, pool_id, chunk_lo, chunk_hi, offset, data.data(), data.size(), rep_n, rep_w, &out_len);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_len;
    }

    Result<uint64_t> seal(
        uint32_t pool_id,
        uint64_t chunk_lo,
        uint64_t chunk_hi,
        uint8_t rep_n,
        uint8_t rep_w
    ) {
        uint64_t out_len = 0;
        int32_t rc = morze_snode_seal(ptr_, pool_id, chunk_lo, chunk_hi, rep_n, rep_w, &out_len);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_len;
    }

    Result<void> del(
        uint32_t pool_id,
        uint64_t chunk_lo,
        uint64_t chunk_hi,
        uint8_t rep_n,
        uint8_t rep_w
    ) {
        int32_t rc = morze_snode_delete(ptr_, pool_id, chunk_lo, chunk_hi, rep_n, rep_w);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<void> enable_rdma(
        const std::string& dev_name,
        int gid_index = -1,
        size_t threshold_bytes = 65536
    ) {
        int32_t rc = morze_snode_enable_rdma(
            ptr_, dev_name.c_str(), static_cast<int32_t>(gid_index), threshold_bytes);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

private:
    MorzeSnodeClient* ptr_;
};

class GpuSnodeClient {
public:
    GpuSnodeClient() noexcept : ptr_(nullptr) {}
    explicit GpuSnodeClient(MorzeGpuSnodeClient* ptr) noexcept : ptr_(ptr) {}

    GpuSnodeClient(const GpuSnodeClient&) = delete;
    GpuSnodeClient& operator=(const GpuSnodeClient&) = delete;

    GpuSnodeClient(GpuSnodeClient&& other) noexcept : ptr_(other.ptr_) {
        other.ptr_ = nullptr;
    }

    GpuSnodeClient& operator=(GpuSnodeClient&& other) noexcept {
        if (this != &other) {
            close();
            ptr_ = other.ptr_;
            other.ptr_ = nullptr;
        }
        return *this;
    }

    ~GpuSnodeClient() noexcept { (void)close(); }

    Result<void> close() noexcept {
        if (ptr_ != nullptr) {
            int32_t rc = morze_gpu_snode_close(ptr_);
            ptr_ = nullptr;
            if (rc != MORZE_OK) return detail::last_error(rc);
        }
        return Result<void>::ok_result();
    }

    MorzeGpuSnodeClient* raw() const noexcept { return ptr_; }
    explicit operator bool() const noexcept { return ptr_ != nullptr; }

    static Result<GpuSnodeClient> open(
        const std::string& anchor_json,
        const std::string& rdma_dev = "",
        GpuRdmaMode mode = GpuRdmaMode::Strict,
        bool allow_peermem = false
    ) {
        const char* dev = rdma_dev.empty() ? nullptr : rdma_dev.c_str();
        MorzeGpuSnodeClient* ptr = morze_gpu_snode_open(
            anchor_json.c_str(), dev, static_cast<uint8_t>(mode), allow_peermem ? 1 : 0);
        if (!ptr) {
            return detail::last_error(MORZE_ERR_IO);
        }
        return GpuSnodeClient(ptr);
    }

    Result<size_t> get_into_gpu(
        uint32_t pool_id,
        uint64_t chunk_lo,
        uint64_t chunk_hi,
        uint8_t rep_n,
        uint8_t rep_w,
        void* dev_ptr,
        size_t len,
        void* cuda_stream = nullptr
    ) {
        size_t out_bytes_read = 0;
        int32_t rc = morze_gpu_snode_get_into_ptr(
            ptr_, pool_id, chunk_lo, chunk_hi, rep_n, rep_w,
            dev_ptr, len, cuda_stream, &out_bytes_read);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_bytes_read;
    }

    Result<size_t> get_range_into_gpu(
        uint32_t pool_id,
        uint64_t chunk_lo,
        uint64_t chunk_hi,
        uint64_t offset,
        uint32_t req_len,
        uint8_t rep_n,
        uint8_t rep_w,
        void* dev_ptr,
        size_t len,
        void* cuda_stream = nullptr
    ) {
        size_t out_bytes_read = 0;
        int32_t rc = morze_gpu_snode_get_range_into_ptr(
            ptr_, pool_id, chunk_lo, chunk_hi, offset, req_len, rep_n, rep_w,
            dev_ptr, len, cuda_stream, &out_bytes_read);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_bytes_read;
    }

    Result<void> put_from_gpu(
        uint32_t pool_id,
        uint64_t chunk_lo,
        uint64_t chunk_hi,
        uint8_t rep_n,
        uint8_t rep_w,
        const void* dev_ptr,
        size_t len,
        void* cuda_stream = nullptr
    ) {
        int32_t rc = morze_gpu_snode_put_from_ptr(
            ptr_, pool_id, chunk_lo, chunk_hi, rep_n, rep_w,
            dev_ptr, len, cuda_stream);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<uint64_t> append_from_gpu(
        uint32_t pool_id,
        uint64_t chunk_lo,
        uint64_t chunk_hi,
        uint64_t offset,
        uint8_t rep_n,
        uint8_t rep_w,
        const void* dev_ptr,
        size_t len,
        void* cuda_stream = nullptr
    ) {
        uint64_t out_new_len = 0;
        int32_t rc = morze_gpu_snode_append_from_ptr(
            ptr_, pool_id, chunk_lo, chunk_hi, offset, rep_n, rep_w,
            dev_ptr, len, cuda_stream, &out_new_len);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_new_len;
    }

    Result<size_t> evict_ptr(uint64_t dev_ptr) {
        size_t out_evicted = 0;
        int32_t rc = morze_gpu_snode_evict_ptr(ptr_, dev_ptr, &out_evicted);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_evicted;
    }

private:
    MorzeGpuSnodeClient* ptr_;
};

class GpuFsClient {
public:
    GpuFsClient() noexcept : ptr_(nullptr) {}
    explicit GpuFsClient(MorzeGpuFsClient* ptr) noexcept : ptr_(ptr) {}

    GpuFsClient(const GpuFsClient&) = delete;
    GpuFsClient& operator=(const GpuFsClient&) = delete;

    GpuFsClient(GpuFsClient&& other) noexcept : ptr_(other.ptr_) {
        other.ptr_ = nullptr;
    }

    GpuFsClient& operator=(GpuFsClient&& other) noexcept {
        if (this != &other) {
            close();
            ptr_ = other.ptr_;
            other.ptr_ = nullptr;
        }
        return *this;
    }

    ~GpuFsClient() noexcept { (void)close(); }

    Result<void> close() noexcept {
        if (ptr_ != nullptr) {
            int32_t rc = morze_gpu_fs_close(ptr_);
            ptr_ = nullptr;
            if (rc != MORZE_OK) return detail::last_error(rc);
        }
        return Result<void>::ok_result();
    }

    MorzeGpuFsClient* raw() const noexcept { return ptr_; }
    explicit operator bool() const noexcept { return ptr_ != nullptr; }

    static Result<GpuFsClient> open(
        const std::string& anchor_json,
        const std::string& rdma_dev = "",
        GpuRdmaMode mode = GpuRdmaMode::Strict,
        bool allow_peermem = false
    ) {
        const char* dev = rdma_dev.empty() ? nullptr : rdma_dev.c_str();
        MorzeGpuFsClient* ptr = morze_gpu_fs_open(
            anchor_json.c_str(), dev, static_cast<uint8_t>(mode), allow_peermem ? 1 : 0);
        if (!ptr) {
            return detail::last_error(MORZE_ERR_IO);
        }
        return GpuFsClient(ptr);
    }

    Result<size_t> read_into_gpu(
        const std::string& path,
        uint64_t offset,
        size_t len,
        void* dev_ptr,
        void* cuda_stream = nullptr
    ) {
        size_t out_bytes_read = 0;
        int32_t rc = morze_gpu_fs_read_into_ptr(
            ptr_, path.c_str(), offset, len, dev_ptr, cuda_stream, &out_bytes_read);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_bytes_read;
    }

    Result<void> write_from_gpu(
        const std::string& path,
        const void* dev_ptr,
        size_t len,
        void* cuda_stream = nullptr
    ) {
        int32_t rc = morze_gpu_fs_write_from_ptr(
            ptr_, path.c_str(), dev_ptr, len, cuda_stream);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return Result<void>::ok_result();
    }

    Result<uint64_t> append_from_gpu(
        const std::string& path,
        const void* dev_ptr,
        size_t len,
        void* cuda_stream = nullptr
    ) {
        uint64_t out_new_size = 0;
        int32_t rc = morze_gpu_fs_append_from_ptr(
            ptr_, path.c_str(), dev_ptr, len, cuda_stream, &out_new_size);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_new_size;
    }

    Result<size_t> evict_ptr(uint64_t dev_ptr) {
        size_t out_evicted = 0;
        int32_t rc = morze_gpu_fs_evict_ptr(ptr_, dev_ptr, &out_evicted);
        if (rc != MORZE_OK) return detail::last_error(rc);
        return out_evicted;
    }

private:
    MorzeGpuFsClient* ptr_;
};

} // namespace morze

#endif // MORZE_HPP
