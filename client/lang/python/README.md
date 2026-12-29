# Morze Python Client

Python bindings backed by the native PyO3 extension (`morze._native`, built
from `client/lang/python/` as an `abi3-py312` wheel for Python >= 3.12).
No third-party Python packages are required at import time.

## Install

```bash
# Editable install (builds morze._native with maturin and Rust toolchain):
pip install -e client/lang/python

# Optional PyTorch extra for GPU RDMA checkpoint examples:
pip install -e "client/lang/python[pytorch]"
```

## Basic Filesystem Usage

`FsClient` handles are **not** thread-safe. Always open them with a `with`
block (or call `close()` explicitly) on the creating thread.

```python
from morze import FsClient, rdma_available

with FsClient.open_anchor("/etc/morze/anchor.json") as fs:
    if rdma_available():
        fs.enable_rdma("mlx5_0", gid_index=-1, threshold_bytes=65536)

    fs.mkdir("/data")
    fs.create("/data/hello.txt")
    fs.write_append("/data/hello.txt", b"hello morze")

    epoch = fs.lock_file("/data/hello.txt", owner_id=1, ttl_ms=30000)
    fs.unlock_file("/data/hello.txt", owner_id=1, lease_epoch=epoch)

    print(fs.read_file("/data/hello.txt"))
    print(fs.listdir("/data"))

    # Pythonic file-like handles (modes: "rb", "ab", "wb"):
    with fs.open("/data/hello.txt", "rb") as f:
        print(f.read(5))
```

## GPUDirect RDMA Usage

`GpuSnodeClient` and `GpuFsClient` are compiled with `morze-gpu-rdma`
unconditionally (`libcuda.so.1` is loaded dynamically at runtime; no
compile-time CUDA Toolkit is required).

- Raw device-pointer methods (`get_into_ptr`, `get_range_into_ptr`,
  `put_from_ptr`, `append_from_ptr`, `read_into_ptr`, `write_from_ptr`):
  **call `evict_ptr(dev_ptr)` before freeing that CUDA allocation** so cached
  RDMA memory regions are deregistered before the virtual address can be reused.
- Duck-typed CUDA tensor helpers (`read_into_tensor`, `write_from_tensor`,
  `append_from_tensor`) register generation-guarded weakref finalizers (keyed
  on `untyped_storage()` when available) that call `evict_ptr(dev_ptr)` on
  collection. Non-weakrefable tensor objects emit a `RuntimeWarning`.
- `write_from_ptr` and `write_from_tensor` **append** to an existing file (they
  do not truncate). Create the target file first via `FsClient.create`.
- Closing the client (or exiting its `with` block) deregisters all remaining
  cached MRs.
- `morze.pytorch.save_state_dict` and `load_state_dict` accept
  `evict_after=True` and expose `evict_state_dict(gpu_fs, state_dict)`.

```python
import torch
from morze import FsClient, GpuFsClient, GpuRdmaMode, gpu_rdma_available

mode = GpuRdmaMode.STRICT if gpu_rdma_available() else GpuRdmaMode.ALLOW_HOST_STAGING
with (
    FsClient.open_anchor("/etc/morze/anchor.json") as fs,
    GpuFsClient.open_anchor("/etc/morze/anchor.json", rdma_dev="mlx5_0", mode=mode) as gfs,
):
    fs.mkdir("/gpu")
    fs.create("/gpu/sample.bin")

    src = torch.arange(1024, dtype=torch.uint8, device="cuda")
    gfs.write_from_tensor("/gpu/sample.bin", src)
    dst = torch.zeros_like(src)
    gfs.read_into_tensor("/gpu/sample.bin", dst)
    assert torch.equal(src, dst)
    gfs.evict_tensor(src)
    gfs.evict_tensor(dst)
```

See `examples/pytorch_gpu_rdma.py` for a runnable PyTorch `state_dict`
round-trip CLI:

```bash
python3 client/lang/python/examples/pytorch_gpu_rdma.py \
    --anchor /etc/morze/anchor.json \
    --rdma-dev mlx5_0 \
    --mode staging \
    --checkpoint-dir /gpu/mlp_ckpt
```

## Build and Tests

```bash
bazel test --config=integration --jobs=4 //client/lang/python:test_morze
```
