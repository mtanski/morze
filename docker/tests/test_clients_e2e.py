"""Client E2E tests (Python + C++ FFI + morze-ctl + snode-fsck) in Compose."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from morze import FsClient


@pytest.mark.clients
def test_morze_ctl_cluster_checks(cluster_ready: Path) -> None:
    for args in (
        ("nodes",),
        ("pools",),
        ("fs", "ls", "/"),
    ):
        proc = subprocess.run(
            ["morze-ctl", "--anchor", str(cluster_ready), *args],
            check=True,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert proc.returncode == 0, f"morze-ctl {args} failed: {proc.stderr}"


@pytest.mark.clients
def test_cpp_smoke_e2e(cluster_ready: Path, tmp_path: Path) -> None:
    cpp_src = Path(__file__).parent / "cpp_smoke.cpp"
    cpp_inc = os.environ.get("MORZE_CPP_INCLUDE", "/opt/morze/cpp/include")
    ffi_inc = os.environ.get("MORZE_FFI_INCLUDE", "/opt/morze/ffi/include")
    lib_dir = str(Path(os.environ.get("MORZE_FFI_LIB", "/usr/local/bin/libmorze_ffi.so")).parent)
    out_bin = tmp_path / "cpp_smoke"

    subprocess.run(
        [
            "g++",
            "-std=c++20",
            "-O2",
            "-Wall",
            "-Wextra",
            "-fno-exceptions",
            f"-I{cpp_inc}",
            f"-I{ffi_inc}",
            str(cpp_src),
            "-o",
            str(out_bin),
            f"-L{lib_dir}",
            f"-Wl,-rpath,{lib_dir}",
            "-lmorze_ffi",
            "-lpthread",
            "-ldl",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )

    proc = subprocess.run(
        [str(out_bin), str(cluster_ready)],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert "cpp_smoke OK" in proc.stdout


@pytest.mark.clients
def test_python_fs_client_e2e(cluster_ready: Path) -> None:
    test_dir = Path("/py_e2e")
    test_file = test_dir / "sample.bin"
    first = b"hello-"
    second = b"morze-e2e-payload"
    expected = first + second

    with FsClient.open_anchor(cluster_ready) as fs:
        fs.mkdir(test_dir)

        with fs.open(test_file, "wb") as wf:
            written = wf.write(first)
            assert written == len(first)

        with fs.open(test_file, "ab") as af:
            written = af.write(second)
            assert written == len(second)

        st = fs.stat(test_file)
        assert st["size"] == len(expected)

        entries = fs.readdir(test_dir)
        entry_names = {
            e[0]
            if isinstance(e, (list, tuple)) and e
            else e["name"]
            if isinstance(e, dict) and "name" in e
            else str(e)
            for e in entries
        }
        assert "sample.bin" in entry_names, f"expected sample.bin in {entries!r}"

        with fs.open(test_file, "rb") as rf:
            assert rf.tell() == 0
            buf = bytearray(len(expected))
            n = rf.readinto(buf)
            assert n == len(expected)
            assert bytes(buf) == expected
            assert rf.tell() == len(expected)

            pos = rf.seek(len(first), os.SEEK_SET)
            assert pos == len(first)
            tail = bytearray(len(second))
            assert rf.readinto(tail) == len(second)
            assert bytes(tail) == second

            rf.seek(0, os.SEEK_SET)
            assert rf.tell() == 0

        fs.unlink(test_file)


@pytest.mark.clients
def test_snode_fsck_images(cluster_ready: Path, tmp_path: Path) -> None:
    raw = os.environ.get("MORZE_SNODE_IMAGES", "")
    images = [Path(p.strip()) for p in raw.split(",") if p.strip()]
    accessible = [p for p in images if p.is_file() and os.access(p, os.R_OK)]
    if not accessible:
        pytest.skip("no readable snode disk images mounted in test container")

    for img in accessible:
        # snode-fsck opens images read-write, so run against a writable copy
        # instead of touching the live snode mount.
        snapshot = tmp_path / img.name
        shutil.copyfile(img, snapshot)
        proc = subprocess.run(
            ["snode-fsck", "fsck", str(snapshot)],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc.returncode == 0, (
            f"snode-fsck fsck {img} failed (rc={proc.returncode}): "
            f"{proc.stdout}\n{proc.stderr}"
        )
