# Morze C++20 Client

Header-only RAII C++20 wrapper (`include/morze.hpp`) over the C ABI
(`../ffi/include/morze.h`), designed for `-fno-exceptions` builds.

## Layout

- `include/morze.hpp` - RAII classes (`FsClient`, `AppendHandle`, `ReadHandle`,
  `FsPool`, `SnodeClient`, `GpuSnodeClient`, `GpuFsClient`, `Bytes`),
  `Result<T>`, `Error`, and `GpuRdmaMode`
- `tests/e2e_cpp.cpp` - end-to-end test spawning `cnode`, `snode`, `lfsnode`,
  and validating `FsClient`, `AppendHandle`, `SnodeClient`, and null-handle
  `evict_ptr` behavior
- `bench/append_bench.cpp` - C++ append throughput benchmark
- `BUILD.bazel` - `morze_cpp` (`cc_library`), `append_bench`, and `e2e_cpp`
- `Makefile` - standalone `g++ -std=c++20 -fno-exceptions` build linking
  `target/release/libmorze_ffi.a`

## Build and Test

### Bazel

```bash
bazel build //client/lang/cpp:morze_cpp //client/lang/cpp:append_bench
bazel test --config=integration --jobs=4 //client/lang/cpp:e2e_cpp
```

### Make (linking Cargo release library)

Build the Rust FFI static library first, then compile with `make`:

```bash
cargo build --release -p morze-ffi
make -C client/lang/cpp
```

Compiler/linker flags used by `Makefile`:

```text
CXXFLAGS: -std=c++20 -O3 -Wall -Wextra -Werror -fno-exceptions -Iinclude -I../ffi/include
LDFLAGS:  ../../../target/release/libmorze_ffi.a -lisal -lpthread -ldl -lm
```

## RAII Usage Example

All handles are move-only and close automatically on scope exit. Fallible calls
return `morze::Result<T>` (no C++ exceptions thrown).

```cpp
#include <cstdint>
#include <cstdio>
#include <span>
#include <string>
#include <vector>

#include "morze.hpp"

int main() {
    auto fs_res = morze::FsClient::open_anchor("/etc/morze/anchor.json");
    if (!fs_res.ok()) {
        std::fprintf(stderr, "open_anchor failed (%d): %s\n",
                     fs_res.error().code, fs_res.error().message.c_str());
        return 1;
    }
    morze::FsClient& fs = fs_res.value();

    (void)fs.mkdir("/cpp");
    auto cr = fs.create("/cpp/log.bin");
    if (!cr.ok()) {
        return 1;
    }

    morze::AppendOpts opts{};
    opts.rep_n = 3;
    opts.rep_w = 2;
    opts.commit_mode = MORZE_COMMIT_ON_SEAL_OR_ROLLOVER;
    opts.max_chunk_bytes = 64 * 1024 * 1024;

    auto ah_res = fs.open_append("/cpp/log.bin", opts);
    if (!ah_res.ok()) {
        return 1;
    }
    morze::AppendHandle& ah = ah_res.value();

    std::string msg = "hello morze cpp";
    std::span<const uint8_t> bytes(
        reinterpret_cast<const uint8_t*>(msg.data()), msg.size());
    if (!ah.append(fs, bytes).ok()) {
        return 1;
    }
    // close() always frees the native handle, even on error.
    if (!ah.close(fs).ok()) {
        return 1;
    }

    auto rh_res = fs.open_read("/cpp/log.bin");
    if (!rh_res.ok()) {
        return 1;
    }
    std::vector<uint8_t> buf(rh_res.value().size());
    auto n = rh_res.value().read_at(fs, 0, buf);
    if (!n.ok()) {
        return 1;
    }
    return 0;
}
```

## Thread Safety and Handle Lifetimes

- `FsClient`, `AppendHandle`, `ReadHandle`, `SnodeClient`, `GpuSnodeClient`,
  and `GpuFsClient` are **not** thread-safe. Serialize concurrent access
  externally or share a `morze::FsPool`.
- `AppendHandle` and `ReadHandle` borrow the `FsClient` passed to their
  methods; keep `FsClient` alive until derived handles are closed or destroyed.
- `AppendHandle::close(fs)` flushes metadata, seals, and always frees the
  native pointer (even when returning an error). The destructor calls
  `morze_append_free()` without flushing if `close(fs)` was not called.
- Buffers crossing the C ABI are bounded by `MORZE_MAX_FFI_BUF_BYTES` (64 MiB).

## GPUDirect RDMA and MR Eviction

`GpuSnodeClient::open` and `GpuFsClient::open` take the **anchor JSON text**
(not a file path), an optional RDMA device name (`""` for auto-selection), and
`GpuRdmaMode` (`Strict` or `AllowHostStaging`).

- When passing raw CUDA device pointers to `get_into_gpu`,
  `get_range_into_gpu`, `put_from_gpu`, `append_from_gpu`, `read_into_gpu`, or
  `write_from_gpu`, **call `evict_ptr(reinterpret_cast<uint64_t>(dev_ptr))`
  before freeing that CUDA allocation**. This deregisters cached RDMA memory
  regions before CUDA can reuse the virtual address.
- `GpuFsClient::write_from_gpu` appends to `path` (does not truncate).
- Calling `evict_ptr` on a default-constructed (null) handle returns
  `MORZE_ERR_INVALID_ARG`.
- Closing the client (or destroying it) deregisters remaining cached MRs.
