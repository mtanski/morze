# Morze Go Client (CGo)

Go bindings (`module morze/client/lang/go`, Go >= 1.22) over
`client/lang/ffi/include/morze.h`, statically linking
`target/release/libmorze_ffi.a`.

## Layout

- `morze.go` - status codes, option types, `DirEntry`, `Error`, and capability helpers
- `snode.go` - `SnodeClient` raw chunk operations (`Put`, `Get`, `Append`, `Seal`, `Delete`, `EnableRDMA`)
- `fs.go` - `FsClient` metadata, file, lock, seal, and `Fsck` operations
- `handles.go` - `AppendHandle` (`io.WriteCloser`) and `ReadHandle` (cached extent range reads)
- `pool.go` - concurrent `FsPool` (`sync.RWMutex`) including EC, ULRC, and `ReencodeFile*` helpers
- `gpu.go` - `GpuSnodeClient` and `GpuFsClient` with explicit `EvictPtr`
- `cgo_cargo.go` - Cargo static-library link directives for non-Bazel builds (`//go:build !bazel`)

## Prerequisites

Build the Rust FFI static library and cluster binaries first (for non-Bazel
builds or local testing):

```bash
cargo build --release -p morze-ffi -p cnode -p snode -p lfsnode -p morze-ctl
```

## Quick Usage Example

```go
package main

import (
	"fmt"
	"log"
	"os"

	morze "morze/client/lang/go"
)

func main() {
	fs, err := morze.OpenAnchor("/etc/morze/anchor.json")
	if err != nil {
		log.Fatal(err)
	}
	defer fs.Close()

	if morze.RdmaAvailable() {
		if err := fs.EnableRDMA("mlx5_0", -1, 65536); err != nil {
			log.Fatal(err)
		}
	}

	if _, err := fs.Mkdir("/go"); err != nil {
		log.Fatal(err)
	}
	if _, err := fs.Create("/go/hello.txt"); err != nil {
		log.Fatal(err)
	}

	ah, err := fs.OpenAppend("/go/hello.txt", morze.AppendOpts{
		RepN:          3,
		RepW:          2,
		CommitMode:    morze.CommitOnSealOrRollover,
		MaxChunkBytes: 64 * 1024 * 1024,
	})
	if err != nil {
		log.Fatal(err)
	}
	if _, err := ah.Append([]byte("hello morze go")); err != nil {
		_ = ah.Close()
		log.Fatal(err)
	}
	if err := ah.Close(); err != nil {
		log.Fatal(err)
	}

	rh, err := fs.OpenRead("/go/hello.txt")
	if err != nil {
		log.Fatal(err)
	}
	defer rh.Close()

	buf := make([]byte, rh.Size())
	n, err := rh.ReadAt(buf, 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(buf[:n]))

	// Note: OpenGpuFs / OpenGpuSnode take the anchor JSON text, not a file path.
	if morze.GpuRdmaAvailable() {
		anchorJSON, err := os.ReadFile("/etc/morze/anchor.json")
		if err != nil {
			log.Fatal(err)
		}
		gfs, err := morze.OpenGpuFs(string(anchorJSON), "mlx5_0", morze.GpuRdmaAllowHostStaging, false)
		if err != nil {
			log.Fatal(err)
		}
		defer gfs.Close()
		// Pass CUDA devPtr, then call gfs.EvictPtr(uint64(uintptr(devPtr))) before freeing.
	}
}
```

For multi-goroutine workloads, prefer `morze.OpenPool("/etc/morze/anchor.json", maxClients)`.

## Build and Test

```bash
# Bazel integration suite (recommended; builds and wires cluster binaries):
bazel test --config=integration --jobs=4 //client/lang/go:morze_test

# Direct Go build check after `cargo build --release -p morze-ffi`:
cd client/lang/go && go build ./...
```

The integration test suite spawns real `cnode`, ExtentFs `snode` (formatted
with `snode-fsck format-extent`), and `lfsnode` processes and cleans them up
automatically via `tb.Cleanup`.

## Handle Lifetime and GPUDirect RDMA Eviction

- `FsClient`, `SnodeClient`, `GpuFsClient`, and `GpuSnodeClient` serialize all
  calls with an internal `sync.Mutex` (and derived `AppendHandle` /
  `ReadHandle` share their parent `FsClient`'s mutex).
- `FsPool` uses a `sync.RWMutex` so concurrent operations run in parallel while
  `Close()` waits for them to drain.
- Every wrapper registers a `runtime.SetFinalizer` safety net and clears it on
  `Close()`, which is idempotent and safe to call multiple times. Always call
  `Close()` explicitly to release native resources promptly.
- `OpenAnchor`, `OpenSnodeAnchor`, and `OpenPool` take an anchor **file path**.
  `OpenGpuSnode` and `OpenGpuFs` take the raw **anchor JSON string**.
- When passing raw CUDA device pointers to `GpuSnodeClient` or `GpuFsClient`,
  call `EvictPtr(uint64(uintptr(devPtr)))` before freeing that CUDA allocation
  so cached RDMA memory regions are deregistered before the virtual address can
  be reused.
- `GpuFsClient.WriteFromPtr` appends to `path` (does not truncate).
