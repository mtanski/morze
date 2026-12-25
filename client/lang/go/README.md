# Morze Go Client (CGo)

Go bindings over `client/lang/ffi/include/morze.h`, statically linking
`target/release/libmorze_ffi.a`.

## Layout

- `morze.go` - status codes, option types, error decoding, and shared helpers
- `snode.go` - `SnodeClient` raw chunk operations
- `fs.go` - `FsClient` metadata, file, lock, and seal operations
- `handles.go` - `AppendHandle` and `ReadHandle` streaming/cached handles
- `pool.go` - thread-safe `FsPool` including EC and ULRC helpers
- `gpu.go` - `GpuSnodeClient` and `GpuFsClient` with explicit `EvictPtr`
- `cgo_cargo.go` - Cargo static-library link directives for non-Bazel builds

## Prerequisites

Build the Rust FFI static library and cluster binaries first:

```bash
cargo build --release -p morze-ffi -p cnode -p snode -p lfsnode -p morze-ctl
```

## Build, Test, and Benchmark

```bash
bazel test --config=integration --jobs=4 //client/lang/go:morze_test
```

The end-to-end tests spawn real `cnode`, ExtentFs `snode` (formatted with
`snode-fsck format-extent`), and `lfsnode` processes and clean them up
automatically via `tb.Cleanup`.

## Handle Lifetime and GPUDirect RDMA Eviction

Every native handle wrapper registers a `runtime.SetFinalizer` safety net and
clears it on `Close()`, which is idempotent and safe to call multiple times.
Always call `Close()` explicitly when done to release resources promptly.

When passing raw CUDA device pointers to `GpuSnodeClient` or `GpuFsClient`,
call `EvictPtr(devPtr)` before freeing that CUDA allocation so cached RDMA
memory regions are deregistered before the virtual address can be reused.
