# Morze Python Client

Python bindings backed by the native PyO3 extension (`morze._native`, built
from `client/lang/python/` as an `abi3-py312` wheel for Python >= 3.12).
No third-party Python packages are required at import time.

## Install

```bash
# Editable install (builds morze._native with maturin/Rust toolchain):
pip install -e client/lang/python
# Optional PyTorch extra for GPU RDMA examples:
pip install -e "client/lang/python[pytorch]"
```

## Basic filesystem usage

```python
from morze import FsClient, rdma_available

with FsClient.open_anchor("/path/to/cnode.anchor") as fs:
    if rdma_available():
        fs.enable_rdma("mlx5_0", gid_index=-1, threshold_bytes=65536)
    fs.mkdir("/data")
    fs.create("/data/hello.txt")
    fs.write_append("/data/hello.txt", b"hello morze")
    epoch = fs.lock_file("/data/hello.txt", owner_id=1, ttl_ms=30000)
    fs.unlock_file("/data/hello.txt", owner_id=1, lease_epoch=epoch)
    print(fs.read_file("/data/hello.txt"))
```

## GPUDirect RDMA usage

`GpuSnodeClient` and `GpuFsClient` are compiled with `morze-gpu-rdma`
unconditionally (`libcuda.so.1` is loaded dynamically at runtime).

- Raw device-pointer methods (`get_into_ptr`, `get_range_into_ptr`,
  `put_from_ptr`, `append_from_ptr`, `read_into_ptr`, `write_from_ptr`):
  **call `evict_ptr(dev_ptr)` before freeing that CUDA allocation** so cached
  RDMA memory regions are deregistered before the virtual address can be reused.
- Duck-typed CUDA tensor helpers (`read_into_tensor`, `write_from_tensor`,
  `append_from_tensor`) register weakref finalizers that call
  `evict_ptr(dev_ptr)` on collection. Closing the client (or exiting its
  `with` block) deregisters all remaining cached MRs.
- `morze.pytorch.save_state_dict` and `load_state_dict` accept
  `evict_after=True` and provide `evict_state_dict(gpu_fs, state_dict)`.

```python
import torch
from morze import GpuFsClient, GpuRdmaMode, gpu_rdma_available

mode = GpuRdmaMode.STRICT if gpu_rdma_available() else GpuRdmaMode.ALLOW_HOST_STAGING
with GpuFsClient.open_anchor("/path/to/cnode.anchor", rdma_dev="mlx5_0", mode=mode) as gfs:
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
    --checkpoint-dir /gpu/mlp_ckpt
```

## Tests

```bash
bazel test --config=integration --jobs=4 //client/lang/python:test_morze
```
