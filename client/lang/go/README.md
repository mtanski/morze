# Morze Go Client (CGo)

Go bindings over `client/lang/ffi/include/morze.h`, statically linking
`target/release/libmorze_ffi.a`.

## Prerequisites

Build the Rust FFI static library and cluster binaries first:

```bash
cargo build --release -p morze-ffi -p cnode -p snode -p lfsnode -p morze-ctl
```

## Build, Test, and Benchmark

Run tests and benchmarks through `scripts/capped.sh`:

```bash
cd client/lang/go
../../../scripts/capped.sh -m 4G -- go test -v -count=1 ./...
../../../scripts/capped.sh -m 4G -- go test -run='^$' -bench=. -benchtime=200x ./...
```

The E2E tests and benchmarks spawn real `cnode`, `snode` (3 RAM instances with
`--lanes 1`), and `lfsnode` processes from `target/release/` and clean them up
automatically via `tb.Cleanup`.
