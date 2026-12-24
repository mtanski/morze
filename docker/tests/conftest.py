"""Shared pytest fixtures for Morze Docker Compose integration suites."""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import time
from pathlib import Path

import pytest


def _wait_until(desc: str, timeout_s: float, check) -> None:
    deadline = time.monotonic() + timeout_s
    last_err = None
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except Exception as exc:
            last_err = exc
        time.sleep(0.5)
    suffix = f" (last error: {last_err})" if last_err else ""
    raise TimeoutError(f"timed out waiting for {desc}{suffix}")


def _tcp_open(addr: str) -> bool:
    host, port_s = addr.rsplit(":", 1)
    with socket.create_connection((host, int(port_s)), timeout=1.0):
        return True


def _ctl_json(anchor: Path, *args: str):
    proc = subprocess.run(
        ["morze-ctl", "--anchor", str(anchor), *args, "--json"],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    return json.loads(proc.stdout)


@pytest.fixture(scope="session")
def anchor_path() -> Path:
    path = Path(os.environ.get("MORZE_ANCHOR", "/cluster/anchor.json"))
    _wait_until(f"anchor file {path}", 30.0, path.is_file)
    return path


@pytest.fixture(scope="session")
def cluster_ready(anchor_path: Path) -> Path:
    """Wait until cnode, expected snodes, and lfsnode are reachable."""
    expect_snodes = int(os.environ.get("MORZE_EXPECT_SNODES", "1"))
    lfsnode_addr = os.environ.get("MORZE_LFSNODE_ADDR", "")

    if shutil.which("morze-ctl") is not None:
        _wait_until(
            "cnode Raft leader election",
            45.0,
            lambda: bool(_ctl_json(anchor_path, "status").get("leader_id")),
        )
        _wait_until(
            f"{expect_snodes} registered snode(s)",
            45.0,
            lambda: len(_ctl_json(anchor_path, "nodes")) >= expect_snodes,
        )

    if lfsnode_addr and shutil.which("morze-ctl") is not None:
        _wait_until(
            f"lfsnode serving root filesystem ({lfsnode_addr})",
            45.0,
            lambda: subprocess.run(
                ["morze-ctl", "--anchor", str(anchor_path), "fs", "ls", "/"],
                capture_output=True,
                text=True,
                timeout=10,
            ).returncode == 0,
        )

    return anchor_path
