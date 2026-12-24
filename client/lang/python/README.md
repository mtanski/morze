# Morze Python Client

Python bindings backed by a native PyO3 extension (`morze._native`, built from
`client/lang/python/` as an `abi3-py312` wheel for Python >= 3.12) with a
pure-stdlib `ctypes` fallback against `libmorze_ffi.so`. No third-party Python
packages are required at import time.

## Library discovery

When `morze._native` is not installed, the `ctypes` fallback searches for
`libmorze_ffi.so` in this order:

1. `MORZE_FFI_LIB` environment variable
2. `<repo>/target/release/libmorze_ffi.so`
3. `<repo>/target/debug/libmorze_ffi.so`

Build the shared library from the repository root:

```bash
cargo build --release --manifest-path client/lang/ffi/Cargo.toml
```

## Install

```bash
# Editable install (builds morze._native if maturin/Rust toolchain is present):
pip install -e client/lang/python
# Optional PyTorch extra for GPU RDMA examples:
pip install -e "client/lang/python[pytorch]"
```

## Basic filesystem usage

```python
from morze import FsClient, rdma_available

with FsClient.open_anchor("/path/to/cnode.anchor") as fs:
    if rdma_available():
        fs.enable_rdma("mlx5_0", gid_index=-1, threshold_bytes=16384)
    fs.mkdir("/data")
    fs.create("/data/hello.txt")
    fs.write_append("/data/hello.txt", b"hello morze")
    print(fs.read_file("/data/hello.txt"))
```

## Raw snode usage

```python
from morze import SnodeClient, rdma_available

with SnodeClient.open_anchor("/path/to/cnode.anchor") as sc:
    if rdma_available():
        sc.enable_rdma("mlx5_0")
    sc.put(pool_id=1, chunk_lo=1, chunk_hi=0, data=b"payload")
    data = sc.get(pool_id=1, chunk_lo=1, chunk_hi=0)
```

## GPUDirect RDMA usage

`GpuFsClient` supports raw device pointers (`read_into_ptr`, `write_from_ptr`,
`append_from_ptr`) and duck-typed CUDA tensors (`read_into_tensor`,
`write_from_tensor`) that expose `.data_ptr()`, `.numel()`, `.element_size()`,
and `.is_cuda`. PyTorch and CuPy tensors work without importing `torch`.

```python
import torch
from morze import FsClient, GpuFsClient, GpuRdmaMode, gpu_rdma_available

with FsClient.open_anchor("/path/to/cnode.anchor") as fs:
    mode = GpuRdmaMode.STRICT if gpu_rdma_available() else GpuRdmaMode.ALLOW_HOST_STAGING
    with GpuFsClient(fs, mode=mode) as gfs:
        src = torch.arange(1024, dtype=torch.uint8, device="cuda")
        gfs.write_from_tensor("/gpu/sample.bin", src)
        dst = torch.zeros_like(src)
        gfs.read_into_tensor("/gpu/sample.bin", dst)
        assert torch.equal(src, dst)
```

See `examples/pytorch_gpu_rdma.py` for a runnable CLI example:

```bash
python3 examples/pytorch_gpu_rdma.py \
    --anchor /path/to/cnode.anchor \
    --rdma-dev mlx5_0 \
    --mode staging \
    --path /gpu/roundtrip.bin \
    --size-mb 4
```

## Tests

```bash
python3 -m unittest discover -s tests -v
```
