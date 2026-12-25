"""Live end-to-end Python FsClient test over real cnode + 3 snodes + lfsnode.

Does not require CUDA or RDMA hardware; runs in the standard integration suite.
Fails loudly (never skips) if morze._native or any cluster binary is missing.
"""

import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time
import unittest

import morze


BIN_ENV_VARS = {
    "cnode": "MORZE_CNODE_BIN",
    "snode": "MORZE_SNODE_BIN",
    "lfsnode": "MORZE_LFSNODE_BIN",
    "morze-ctl": "MORZE_CTL_BIN",
}
READY_TIMEOUT_S = 30.0
POLL_INTERVAL_S = 0.2


def _resolve_bin(name: str) -> Path:
    env_key = BIN_ENV_VARS[name]
    override = os.environ.get(env_key)
    if override:
        p = Path(override)
        if p.is_file():
            return p
    raise AssertionError(
        f"missing required cluster binary {name!r} (expected via {env_key})"
    )


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _run_checked(args: list[str]) -> str:
    proc = subprocess.run(args, check=False, capture_output=True, text=True)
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


class TestPythonClusterE2E(unittest.TestCase):
    def setUp(self) -> None:
        self.assertTrue(
            morze.using_pyo3(), "morze._native PyO3 extension must be loaded"
        )
        self._cnode_bin = _resolve_bin("cnode")
        self._snode_bin = _resolve_bin("snode")
        self._lfsnode_bin = _resolve_bin("lfsnode")
        self._ctl_bin = _resolve_bin("morze-ctl")
        self._tmpdir = Path(tempfile.mkdtemp(prefix="morze-py-cluster-e2e-"))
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
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def _spawn(self, name: str, args: list[str]) -> None:
        log_path = self._tmpdir / f"{name}.log"
        fh = open(log_path, "w", encoding="utf-8")
        self._logs[name] = fh
        self._procs[name] = subprocess.Popen(
            args,
            stdin=subprocess.DEVNULL,
            stdout=fh,
            stderr=subprocess.STDOUT,
            text=True,
        )

    def _ctl_ok(self, *args: str) -> str | None:
        proc = subprocess.run(
            [str(self._ctl_bin), "--anchor", str(self.anchor), *args],
            check=False,
            capture_output=True,
            text=True,
        )
        return proc.stdout if proc.returncode == 0 else None

    def _start_cluster(self) -> None:
        cnode_port = _free_tcp_port()
        cnode_addr = f"127.0.0.1:{cnode_port}"
        _run_checked(
            [
                str(self._cnode_bin),
                "init",
                "--peers",
                f"1={cnode_addr}",
                "--out",
                str(self.anchor),
            ]
        )
        self._spawn(
            "cnode-1",
            [
                str(self._cnode_bin),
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

        for i in range(1, 4):
            port = _free_udp_port()
            self._spawn(
                f"snode-{i}",
                [
                    str(self._snode_bin),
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
            "3 snodes registered",
            lambda: (out := self._ctl_ok("node", "list", "--json")) is not None
            and out.count('"node_id"') >= 3,
        )

        _run_checked(
            [
                str(self._ctl_bin),
                "--anchor",
                str(self.anchor),
                "pool",
                "create",
                "--id",
                "1",
                "--name",
                "meta",
                "--domain",
                "rack",
                "--rep",
                "rep:3:2",
                "--allowed",
                "rep:3:2",
                "--is-meta",
            ]
        )

        lfs_port = _free_udp_port()
        self._spawn(
            "lfsnode-1",
            [
                str(self._lfsnode_bin),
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
            [
                str(self._ctl_bin),
                "--anchor",
                str(self.anchor),
                "fs",
                "init",
                "--meta-pool",
                "1",
            ]
        )
        _wait_until(
            "lfsnode root shard lease",
            lambda: self._ctl_ok("fs", "ls", "/") is not None
            and (out := self._ctl_ok("fs", "shards", "--json")) is not None
            and '"leader_lfsnode"' in out
            and '"leader_lfsnode": null' not in out
            and '"leader_lfsnode":null' not in out,
        )

    def test_fs_client_live_cluster_roundtrip(self) -> None:
        payload = b"hello from python live cluster e2e!" * 500
        with morze.FsClient.open_anchor(self.anchor) as fs:
            fs.mkdir("/smoke")
            path = "/smoke/blob.bin"
            with fs.open(path, "wb") as wf:
                wf.write(payload)
            st = fs.stat(path)
            self.assertEqual(int(st["size"]), len(payload))
            self.assertIn("blob.bin", fs.readdir("/smoke"))
            with fs.open(path, "rb") as rf:
                self.assertEqual(rf.read(), payload)
            self.assertEqual(fs.read_range(path, 11, 6), payload[11:17])
            fs.unlink(path)
            with self.assertRaises(morze.MorzeError) as ctx:
                fs.stat(path)
            self.assertEqual(ctx.exception.code, morze.MORZE_ERR_NOT_FOUND)
            with self.assertRaises(morze.MorzeError) as ctx2:
                fs.stat("/smoke/does-not-exist")
            self.assertEqual(ctx2.exception.code, morze.MORZE_ERR_NOT_FOUND)


if __name__ == "__main__":
    unittest.main()
