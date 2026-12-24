"""Optional PyTorch CUDA staging E2E test against live cluster."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.gpu
def test_pytorch_gpu_rdma_staging(cluster_ready: Path) -> None:
    torch = pytest.importorskip("torch")
    if not torch.cuda.is_available():
        pytest.skip("CUDA is not available in this container")

    example = Path("/opt/morze/python/examples/pytorch_gpu_rdma.py")
    assert example.is_file(), f"missing example script: {example}"

    proc = subprocess.run(
        [
            sys.executable,
            str(example),
            "--anchor",
            str(cluster_ready),
            "--mode",
            "staging",
            "--size-mb",
            "1.0",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, (
        f"pytorch_gpu_rdma.py failed (rc={proc.returncode}):\n"
        f"{proc.stdout}\n{proc.stderr}"
    )
    assert "OK:" in proc.stdout
