"""Live end-to-end PyTorch CUDA test over cnode + snode + lfsnode with EC/ULRC recovery.

Exercises:
- Real CUDA tensors on GPU 0 via morze.pytorch.{save_state_dict,load_state_dict}
- Strict mode failing closed without an RDMA HCA/dmabuf
- Healthy round-trips across rep:3:2, ec:4:2:4096, and ulrc:4:2:1:4096 pools
- Transparent EC and ULRC recovery after killing 1 and then 2 snodes
- Running examples/pytorch_gpu_rdma.py as a real subprocess against the live cluster
"""

import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest


PY_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = PY_ROOT.parents[2]
RELEASE_DIR = REPO_ROOT / "target" / "release"
EXAMPLE_SCRIPT = PY_ROOT / "examples" / "pytorch_gpu_rdma.py"
BIN_ENV_VARS = {
    "cnode": "MORZE_CNODE_BIN",
    "snode": "MORZE_SNODE_BIN",
    "lfsnode": "MORZE_LFSNODE_BIN",
    "morze-ctl": "MORZE_CTL_BIN",
}
READY_TIMEOUT_S = 30.0
POLL_INTERVAL_S = 0.2


def _resolve_bin(name: str) -> Path | None:
    env_key = BIN_ENV_VARS[name]
    override = os.environ.get(env_key)
    if override:
        p = Path(override)
        if p.is_file():
            return p
    p = RELEASE_DIR / name
    return p if p.is_file() else None


def _has_preloaded_native() -> bool:
    try:
        from morze import _native  # noqa: F401

        return True
    except Exception:
        return False


def _has_required_bins() -> bool:
    if any(_resolve_bin(name) is None for name in BIN_ENV_VARS):
        return False
    return _has_preloaded_native() or (RELEASE_DIR / "lib_native.so").is_file()


def _require_bins_in_harness() -> bool:
    return bool(os.environ.get("MORZE_CNODE_BIN") or os.environ.get("TEST_SRCDIR"))


def _has_torch_cuda() -> bool:
    try:
        import torch

        return bool(torch.cuda.is_available())
    except Exception:
        return False


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _stage_morze_package(dst_root: Path) -> None:
    dst_pkg = dst_root / "morze"
    shutil.copytree(PY_ROOT / "morze", dst_pkg)
    shutil.copy2(RELEASE_DIR / "lib_native.so", dst_pkg / "_native.so")


def _run_checked(args: list[str], env: dict[str, str] | None = None) -> str:
    proc = subprocess.run(
        args,
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    if proc.returncode != 0:
        raise AssertionError(
            f"command failed ({proc.returncode}): {args}\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return proc.stdout


def _wait_until(desc: str, pred, timeout_s: float = READY_TIMEOUT_S) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if pred():
            return
        time.sleep(POLL_INTERVAL_S)
    raise AssertionError(f"timed out waiting for: {desc}")


@unittest.skipUnless(_has_torch_cuda(), "PyTorch with CUDA is required")
class TestPyTorchClusterE2E(unittest.TestCase):
    def setUp(self) -> None:
        if not _has_required_bins():
            if _require_bins_in_harness():
                self.fail("cluster binaries or morze._native missing under test harness")
            self.skipTest("cluster binaries or morze._native missing")
        self._tmpdir = Path(tempfile.mkdtemp(prefix="morze-py-cuda-e2e-"))
        self._stage_dir: Path | None = None
        if not _has_preloaded_native():
            self._stage_dir = self._tmpdir / "pypath"
            self._stage_dir.mkdir(parents=True, exist_ok=True)
            _stage_morze_package(self._stage_dir)
            sys.path.insert(0, str(self._stage_dir))
            # Ensure fresh import from staged package with _native.so.
            for mod_name in list(sys.modules):
                if mod_name == "morze" or mod_name.startswith("morze."):
                    del sys.modules[mod_name]

        self._procs: dict[str, subprocess.Popen[str]] = {}
        self._logs: dict[str, object] = {}
        self.anchor = self._tmpdir / "anchor.json"
        self._start_cluster()

    def tearDown(self) -> None:
        for name in reversed(list(self._procs)):
            proc = self._procs.pop(name)
            if proc.poll() is None:
                proc.kill()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
        for fh in self._logs.values():
            try:
                fh.close()
            except Exception:
                pass
        if self._stage_dir is not None and str(self._stage_dir) in sys.path:
            sys.path.remove(str(self._stage_dir))
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def _spawn(self, name: str, args: list[str]) -> None:
        log_path = self._tmpdir / f"{name}.log"
        fh = open(log_path, "w", encoding="utf-8")
        self._logs[name] = fh
        proc = subprocess.Popen(
            args,
            stdin=subprocess.DEVNULL,
            stdout=fh,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self._procs[name] = proc

    def _kill(self, name: str) -> None:
        proc = self._procs.pop(name)
        proc.kill()
        proc.wait(timeout=5)

    def _ctl_ok(self, *args: str) -> str | None:
        ctl_bin = _resolve_bin("morze-ctl")
        assert ctl_bin is not None
        proc = subprocess.run(
            [str(ctl_bin), "--anchor", str(self.anchor), *args],
            check=False,
            capture_output=True,
            text=True,
        )
        return proc.stdout if proc.returncode == 0 else None

    def _start_cluster(self) -> None:
        cnode_bin = str(_resolve_bin("cnode"))
        snode_bin = str(_resolve_bin("snode"))
        lfsnode_bin = str(_resolve_bin("lfsnode"))
        ctl_bin = str(_resolve_bin("morze-ctl"))

        cnode_port = _free_tcp_port()
        cnode_addr = f"127.0.0.1:{cnode_port}"
        _run_checked(
            [cnode_bin, "init", "--peers", f"1={cnode_addr}", "--out", str(self.anchor)]
        )
        self._spawn(
            "cnode-1",
            [
                cnode_bin,
                "serve",
                "--id",
                "1",
                "--anchor",
                str(self.anchor),
                "--data",
                str(self._tmpdir / "cnode-1.redb"),
                "--bind",
                cnode_addr,
            ],
        )
        _wait_until(
            "cnode leader",
            lambda: (out := self._ctl_ok("status", "--json")) is not None
            and '"leader_id"' in out
            and '"leader_id": null' not in out
            and '"leader_id":null' not in out,
        )

        for i in range(1, 8):
            port = _free_udp_port()
            self._spawn(
                f"snode-{i}",
                [
                    snode_bin,
                    "--mem",
                    "--lanes",
                    "1",
                    "--bind-ip",
                    "127.0.0.1",
                    "--port",
                    str(port),
                    "--cnode-anchor",
                    str(self.anchor),
                    "--node-id",
                    str(i),
                    "--rack",
                    f"rack-{i}",
                ],
            )
        _wait_until(
            "7 snodes registered",
            lambda: (out := self._ctl_ok("node", "list", "--json")) is not None
            and out.count('"node_id"') >= 7,
        )

        for pool_args in (
            [
                "pool", "create", "--id", "1", "--name", "meta", "--domain", "rack",
                "--rep", "rep:3:2", "--allowed", "rep:3:2", "--is-meta",
            ],
            [
                "pool", "create", "--id", "2", "--name", "ec42", "--domain", "rack",
                "--rep", "ec:4:2:4096", "--allowed", "ec:4:2:4096",
            ],
            [
                "pool", "create", "--id", "3", "--name", "ulrc421", "--domain", "rack",
                "--rep", "ulrc:4:2:1:4096", "--allowed", "ulrc:4:2:1:4096",
            ],
        ):
            _run_checked([ctl_bin, "--anchor", str(self.anchor), *pool_args])

        lfs_port = _free_udp_port()
        self._spawn(
            "lfsnode-1",
            [
                lfsnode_bin,
                "--id",
                "1",
                "--bind",
                f"127.0.0.1:{lfs_port}",
                "--cnode-anchor",
                str(self.anchor),
                "--lease-ttl-ms",
                "4000",
            ],
        )
        _run_checked(
            [ctl_bin, "--anchor", str(self.anchor), "fs", "init", "--meta-pool", "1"]
        )
        _wait_until(
            "lfsnode root shard lease",
            lambda: self._ctl_ok("fs", "ls", "/") is not None
            and (out := self._ctl_ok("fs", "shards", "--json")) is not None
            and '"leader_lfsnode"' in out
            and '"leader_lfsnode": null' not in out
            and '"leader_lfsnode":null' not in out,
        )

        for fs_args in (
            ["fs", "mkdir", "/gpu_rep"],
            ["fs", "mkdir", "/gpu_ec"],
            ["fs", "settings", "/gpu_ec", "--pool", "2", "--rep", "ec:4:2:4096"],
            ["fs", "mkdir", "/gpu_ulrc"],
            ["fs", "settings", "/gpu_ulrc", "--pool", "3", "--rep", "ulrc:4:2:1:4096"],
        ):
            _run_checked([ctl_bin, "--anchor", str(self.anchor), *fs_args])

    def _make_mlp(self, torch_mod, nn_mod):
        torch_mod.manual_seed(42)
        return nn_mod.Sequential(
            nn_mod.Linear(256, 512),
            nn_mod.ReLU(),
            nn_mod.Linear(512, 128),
        ).to(device="cuda", dtype=torch_mod.float32)

    def _assert_state_equal(self, torch_mod, src_state, dst_state, label: str) -> None:
        for name, src_t in src_state.items():
            self.assertTrue(
                torch_mod.equal(src_t, dst_state[name]),
                f"{label}: tensor {name!r} mismatch",
            )

    def test_pytorch_cuda_roundtrip_strict_and_ec_ulrc_recovery(self) -> None:
        import torch
        from torch import nn

        from morze import FsClient, GpuFsClient, GpuRdmaMode, MorzeError
        from morze.pytorch import load_state_dict, save_state_dict

        src_model = self._make_mlp(torch, nn)
        src_state = {k: v.clone() for k, v in src_model.state_dict().items()}
        stream = torch.cuda.current_stream()

        # 1. Strict mode fails closed without direct GPUDirect RDMA hardware.
        with (
            FsClient.open_anchor(str(self.anchor)) as fs,
            GpuFsClient.open_anchor(str(self.anchor), mode=GpuRdmaMode.STRICT) as gpu_fs,
        ):
            with self.assertRaises(MorzeError):
                save_state_dict(
                    fs, gpu_fs, "/gpu_rep/strict_ckpt", src_state, stream=stream
                )

        # 2. Healthy save + load across rep:3:2, ec:4:2:4096, and ulrc:4:2:1:4096.
        ckpts = ("/gpu_rep/ckpt", "/gpu_ec/ckpt", "/gpu_ulrc/ckpt")
        with (
            FsClient.open_anchor(str(self.anchor)) as fs,
            GpuFsClient.open_anchor(
                str(self.anchor), mode=GpuRdmaMode.ALLOW_HOST_STAGING
            ) as gpu_fs,
        ):
            for ckpt_dir in ckpts:
                save_state_dict(
                    fs, gpu_fs, ckpt_dir, src_state, stream=stream, evict_after=True
                )
                dst_model = self._make_mlp(torch, nn)
                with torch.no_grad():
                    for p in dst_model.parameters():
                        p.zero_()
                dst_state = dst_model.state_dict()
                load_state_dict(
                    fs, gpu_fs, ckpt_dir, dst_state, stream=stream, evict_after=True
                )
                torch.cuda.synchronize()
                self._assert_state_equal(torch, src_state, dst_state, f"healthy:{ckpt_dir}")

        # 3. Run the shipped example script as a real subprocess against EC pool.
        env = os.environ.copy()
        if self._stage_dir is not None:
            env["PYTHONPATH"] = (
                f"{self._stage_dir}:{env['PYTHONPATH']}"
                if env.get("PYTHONPATH")
                else str(self._stage_dir)
            )
        ex_out = _run_checked(
            [
                sys.executable,
                str(EXAMPLE_SCRIPT),
                "--anchor",
                str(self.anchor),
                "--mode",
                "staging",
                "--checkpoint-dir",
                "/gpu_ec/example_ckpt",
            ],
            env=env,
        )
        self.assertIn("OK: verified", ex_out)

        # 4. Kill snode-1 and reload EC + ULRC checkpoints (1 failure).
        self._kill("snode-1")
        time.sleep(0.2)
        with (
            FsClient.open_anchor(str(self.anchor)) as fs,
            GpuFsClient.open_anchor(
                str(self.anchor), mode=GpuRdmaMode.ALLOW_HOST_STAGING
            ) as gpu_fs,
        ):
            for ckpt_dir in ("/gpu_ec/ckpt", "/gpu_ulrc/ckpt"):
                dst_model = self._make_mlp(torch, nn)
                with torch.no_grad():
                    for p in dst_model.parameters():
                        p.zero_()
                dst_state = dst_model.state_dict()
                load_state_dict(
                    fs, gpu_fs, ckpt_dir, dst_state, stream=stream, evict_after=True
                )
                torch.cuda.synchronize()
                self._assert_state_equal(torch, src_state, dst_state, f"1down:{ckpt_dir}")

        # 5. Kill snode-2 and reload EC + ULRC checkpoints (2 failures).
        self._kill("snode-2")
        time.sleep(0.2)
        with (
            FsClient.open_anchor(str(self.anchor)) as fs,
            GpuFsClient.open_anchor(
                str(self.anchor), mode=GpuRdmaMode.ALLOW_HOST_STAGING
            ) as gpu_fs,
        ):
            for ckpt_dir in ("/gpu_ec/ckpt", "/gpu_ulrc/ckpt"):
                dst_model = self._make_mlp(torch, nn)
                with torch.no_grad():
                    for p in dst_model.parameters():
                        p.zero_()
                dst_state = dst_model.state_dict()
                load_state_dict(
                    fs, gpu_fs, ckpt_dir, dst_state, stream=stream, evict_after=True
                )
                torch.cuda.synchronize()
                self._assert_state_equal(torch, src_state, dst_state, f"2down:{ckpt_dir}")


if __name__ == "__main__":
    unittest.main()
