"""SoftRoCE (rdma_rxe) integration tests."""

from __future__ import annotations

from pathlib import Path

import pytest

from morze import (
    FsClient,
    GpuFsClient,
    GpuRdmaMode,
    MorzeError,
    gpu_rdma_available,
    rdma_available,
)


def _first_ib_device() -> str | None:
    ib_dir = Path("/sys/class/infiniband")
    if not ib_dir.is_dir():
        return None
    devices = sorted(p.name for p in ib_dir.iterdir() if p.is_dir())
    return devices[0] if devices else None


@pytest.mark.rdma
def test_rdma_device_and_ffi(cluster_ready: Path) -> None:
    uverbs = Path("/dev/infiniband/uverbs0")
    if not uverbs.exists():
        pytest.skip(
            "/dev/infiniband/uverbs0 is absent; enable SoftRoCE on the host "
            "(modprobe rdma_rxe && rdma link add rxe0 type rxe netdev <iface>)"
        )

    assert rdma_available(), (
        "libmorze_ffi.so reports rdma_available() == False; "
        "build morze-ffi with --features rdma"
    )

    ib_dev = _first_ib_device()
    payload = bytes(range(256)) * 512  # 128 KiB, above default RDMA threshold
    test_dir = "/rdma_e2e_test"
    test_file = f"{test_dir}/roundtrip.bin"

    with FsClient.open_anchor(cluster_ready) as fs:
        if ib_dev is not None:
            fs.enable_rdma(ib_dev, gid_index=-1, threshold_bytes=16384)
        try:
            fs.mkdir(test_dir)
        except MorzeError:
            pass
        try:
            fs.unlink(test_file)
        except MorzeError:
            pass
        try:
            fs.create(test_file)
            written = fs.write_append(test_file, payload)
            assert written == len(payload)
            assert fs.read_file(test_file) == payload
            assert fs.read_range(test_file, 4096, 8192) == payload[4096 : 4096 + 8192]
        finally:
            try:
                fs.unlink(test_file)
            except MorzeError:
                pass
            try:
                fs.rmdir(test_dir)
            except MorzeError:
                pass

    # Strict mode must fail loudly rather than silently falling back to host
    # staging when GPUDirect RDMA (dmabuf or nvidia-peermem) is unavailable.
    if not gpu_rdma_available():
        with pytest.raises(MorzeError):
            GpuFsClient.open_anchor(
                cluster_ready,
                rdma_dev=ib_dev,
                mode=GpuRdmaMode.STRICT,
            )
