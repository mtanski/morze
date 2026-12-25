"""Unit tests for the Morze Python client (PyO3-only native backend)."""

import gc
import json
import os
import pathlib
import py_compile
import tempfile
import unittest
from unittest import mock

import morze
from morze.client import (
    MORZE_ERR_ALREADY_EXISTS,
    MORZE_ERR_NOT_FOUND,
    MORZE_ERR_OFFSET_MISMATCH,
    _fspath_str,
    _native_error_to_morze,
)
from morze.gpu import _resolve_stream, _validate_evict_ptr, _validate_ptr, _validate_tensor
from morze.pytorch import FORMAT_V1, evict_state_dict, load_state_dict, save_state_dict


class _FakeTensor:
    def __init__(
        self,
        ptr: int = 0x1000,
        numel: int = 16,
        element_size: int = 4,
        is_cuda: bool = True,
        contiguous: bool = True,
        dtype: str = "torch.float32",
        shape: tuple[int, ...] | None = None,
        data: bytes | bytearray | None = None,
    ) -> None:
        self._ptr = ptr
        self._numel = numel
        self._element_size = element_size
        self.is_cuda = is_cuda
        self._contiguous = contiguous
        self.dtype = dtype
        self.shape = (numel,) if shape is None else shape
        nbytes = numel * element_size
        if data is None:
            self._data = bytearray(nbytes)
        else:
            if len(data) != nbytes:
                raise ValueError(
                    f"data length {len(data)} does not match nbytes {nbytes}"
                )
            self._data = bytearray(data)

    def data_ptr(self) -> int:
        return self._ptr

    def numel(self) -> int:
        return self._numel

    def element_size(self) -> int:
        return self._element_size

    def is_contiguous(self) -> bool:
        return self._contiguous


class _FakeStream:
    def __init__(self, handle: int) -> None:
        self.cuda_stream = handle


class _BytesPathLike:
    def __fspath__(self) -> bytes:
        return b"/not/a/str"


class _FakeNativeFsClient:
    """In-memory stand-in for morze._native.NativeFsClient."""

    def __init__(self) -> None:
        self.closed = False
        self.rdma_calls: list[tuple[str, int | None, int | None]] = []
        self.dirs: set[str] = {"/"}
        self.files: dict[str, bytearray] = {}
        self.sealed: set[str] = set()
        self.locks: dict[str, tuple[int, int]] = {}
        self.next_inode = 2
        self.next_epoch = 1

    def close(self) -> None:
        self.closed = True

    def enable_rdma(
        self,
        dev_name: str,
        gid_index: int | None = None,
        threshold_bytes: int | None = None,
    ) -> None:
        self.rdma_calls.append((dev_name, gid_index, threshold_bytes))

    def mkdir(self, path: str) -> int:
        self.dirs.add(path)
        ino = self.next_inode
        self.next_inode += 1
        return ino

    def create(self, path: str, data: bytes | None = None) -> int:
        self.files[path] = bytearray(data or b"")
        ino = self.next_inode
        self.next_inode += 1
        return ino

    def rename(self, src: str, dst: str) -> None:
        if src not in self.files:
            raise _FakeNativeNotFoundError(f"not found: {src}")
        self.files[dst] = self.files.pop(src)

    def write_append(self, path: str, data: object) -> int:
        buf = self.files[path]
        buf.extend(memoryview(data).tobytes())  # type: ignore[arg-type]
        return len(buf)

    def read_file(self, path: str) -> bytes:
        return bytes(self.files[path])

    def read_range(self, path: str, offset: int, length: int) -> bytes:
        return bytes(self.files[path][offset : offset + length])

    def lock_file(self, path: str, owner_id: int, ttl_ms: int) -> int:
        epoch = self.next_epoch
        self.next_epoch += 1
        self.locks[path] = (owner_id, epoch)
        return epoch

    def unlock_file(self, path: str, owner_id: int, lease_epoch: int) -> None:
        cur = self.locks.get(path)
        if cur is None:
            return
        cur_owner, cur_epoch = cur
        if cur_owner != owner_id or cur_epoch != lease_epoch:
            raise _FakeNativeError("stale lease_epoch or wrong owner")
        del self.locks[path]

    def seal_file(self, path: str) -> None:
        self.sealed.add(path)

    def stat(self, path: str) -> dict[str, int]:
        if path in self.files:
            return {
                "inode": 10,
                "kind": 1,
                "uid": 0,
                "gid": 0,
                "mode": 0o644,
                "size": len(self.files[path]),
                "ctime_ms": 0,
                "mtime_ms": 0,
            }
        if path in self.dirs:
            return {
                "inode": 1,
                "kind": 0,
                "uid": 0,
                "gid": 0,
                "mode": 0o755,
                "size": 0,
                "ctime_ms": 0,
                "mtime_ms": 0,
            }
        raise _FakeNativeNotFoundError(f"not found: {path}")

    def listdir(self, path: str) -> list[str]:
        prefix = path.rstrip("/") + "/"
        names: set[str] = set()
        for entry in list(self.files) + list(self.dirs):
            if entry.startswith(prefix):
                rest = entry[len(prefix) :]
                if rest:
                    names.add(rest.split("/", 1)[0])
        return sorted(names)

    def unlink(self, path: str) -> None:
        if path not in self.files:
            raise _FakeNativeNotFoundError(f"not found: {path}")
        del self.files[path]

    def rmdir(self, path: str) -> None:
        self.dirs.discard(path)


class _FakeNativeError(Exception):
    pass


class _FakeNativeNotFoundError(_FakeNativeError):
    pass


class _FakeNativeOffsetMismatchError(_FakeNativeError):
    pass


class _FakeNativeMod:
    MorzeError = _FakeNativeError
    MorzeNotFoundError = _FakeNativeNotFoundError
    MorzeOffsetMismatchError = _FakeNativeOffsetMismatchError

    class NativeFsClient:
        @staticmethod
        def open_anchor(path: str) -> _FakeNativeFsClient:
            return _FakeNativeFsClient()


class TestMorzePythonClient(unittest.TestCase):
    def test_exports(self) -> None:
        expected = {
            "FsClient",
            "MorzeReadFile",
            "MorzeWriteFile",
            "GpuSnodeClient",
            "GpuFsClient",
            "GpuRdmaMode",
            "MorzeError",
            "rdma_available",
            "gpu_rdma_available",
            "using_pyo3",
        }
        self.assertTrue(expected.issubset(set(morze.__all__)))
        for name in expected:
            self.assertTrue(hasattr(morze, name), f"missing export: {name}")
        self.assertFalse(hasattr(morze, "_ffi"))

    def test_native_module_loaded_in_bazel(self) -> None:
        self.assertTrue(morze.using_pyo3(), "PyO3 _native extension failed to load")
        self.assertTrue(morze.rdma_available())
        self.assertIsInstance(morze.gpu_rdma_available(), bool)

    def test_py_compile_all_sources(self) -> None:
        pkg_root = pathlib.Path(__file__).resolve().parents[1]
        py_files = sorted(pkg_root.rglob("*.py"))
        self.assertGreaterEqual(len(py_files), 5)
        with tempfile.TemporaryDirectory() as tmpdir:
            for idx, path in enumerate(py_files):
                py_compile.compile(
                    str(path),
                    cfile=os.path.join(tmpdir, f"mod_{idx}.pyc"),
                    doraise=True,
                )

    def test_gpu_rdma_mode_values(self) -> None:
        self.assertEqual(int(morze.GpuRdmaMode.STRICT), 0)
        self.assertEqual(int(morze.GpuRdmaMode.ALLOW_HOST_STAGING), 1)
        self.assertEqual(morze.GpuRdmaMode(0), morze.GpuRdmaMode.STRICT)
        self.assertEqual(morze.GpuRdmaMode(1), morze.GpuRdmaMode.ALLOW_HOST_STAGING)

    def test_pathlike_helpers(self) -> None:
        p = pathlib.Path("/tmp/morze/anchor.json")
        self.assertEqual(_fspath_str(p, "anchor_path"), str(p))
        with self.assertRaises(ValueError):
            _fspath_str("/bad\x00path", "path")
        with self.assertRaises(TypeError):
            _fspath_str(_BytesPathLike(), "path")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            _fspath_str(123, "path")  # type: ignore[arg-type]

    def test_offset_mismatch_error_mapping(self) -> None:
        with mock.patch("morze.client._native_mod", _FakeNativeMod):
            err = _native_error_to_morze(_FakeNativeOffsetMismatchError("offset mismatch"))
            self.assertEqual(err.code, MORZE_ERR_OFFSET_MISMATCH)

    def test_fs_open_rejects_invalid_mode(self) -> None:
        fake = _FakeNativeFsClient()
        fs = morze.FsClient(_native_client=fake)
        with self.assertRaises(ValueError):
            fs.open("/foo", mode="r+")

    def test_fs_client_native_backend_operations(self) -> None:
        fake = _FakeNativeFsClient()
        with mock.patch("morze.client._native_mod", _FakeNativeMod):
            fs = morze.FsClient(_native_client=fake)
            with fs:
                fs.enable_rdma("mlx5_0", gid_index=3, threshold_bytes=4096)
                self.assertEqual(fake.rdma_calls, [("mlx5_0", 3, 4096)])

                self.assertGreater(fs.mkdir("/dir"), 0)
                self.assertGreater(fs.create("/dir/a.bin"), 0)
                self.assertEqual(fs.write_append("/dir/a.bin", b"hello "), 6)
                self.assertEqual(fs.write_append("/dir/a.bin", bytearray(b"world")), 11)
                self.assertEqual(fs.read_file("/dir/a.bin"), b"hello world")
                self.assertEqual(fs.read_range("/dir/a.bin", 6, 5), b"world")
                self.assertEqual(fs.stat("/dir/a.bin")["size"], 11)
                self.assertEqual(fs.readdir("/dir"), ["a.bin"])
                self.assertEqual(fs.listdir("/dir"), ["a.bin"])

                # Fenced lock / unlock.
                epoch = fs.lock_file("/dir/a.bin", 42, 30000)
                self.assertGreater(epoch, 0)
                with self.assertRaises(morze.MorzeError):
                    fs.unlock_file("/dir/a.bin", 42, epoch + 1)
                fs.unlock_file("/dir/a.bin", 42, epoch)

                fs.seal_file("/dir/a.bin")
                self.assertIn("/dir/a.bin", fake.sealed)

                fs.rename("/dir/a.bin", "/dir/b.bin")
                fs.rename("/dir/b.bin", "/dir/a.bin")

                # "wb" truncates/recreates and writes through NativeFsClient.
                with fs.open("/dir/a.bin", "wb") as wf:
                    self.assertEqual(wf.write(b"0123456789"), 10)
                    self.assertEqual(wf.write(b""), 0)
                    self.assertEqual(wf.flush(), 10)

                # "ab" appends through NativeFsClient.
                with fs.open("/dir/a.bin", "ab") as wf:
                    self.assertEqual(wf.write(b"abcdef"), 6)
                    self.assertEqual(wf.flush(), 16)

                # "rb" supports tell/seek/read/readinto.
                with fs.open("/dir/a.bin", "rb") as rf:
                    self.assertEqual(rf.size, 16)
                    self.assertEqual(rf.tell(), 0)
                    self.assertEqual(rf.read(4), b"0123")
                    self.assertEqual(rf.seek(2, os.SEEK_CUR), 6)
                    buf = bytearray(4)
                    self.assertEqual(rf.readinto(buf), 4)
                    self.assertEqual(bytes(buf), b"6789")
                    self.assertEqual(rf.seek(-3, os.SEEK_END), 13)
                    self.assertEqual(rf.read(), b"def")

                fs.unlink("/dir/a.bin")
                with self.assertRaises(morze.MorzeError) as ctx:
                    fs.unlink("/dir/a.bin")
                self.assertEqual(ctx.exception.code, MORZE_ERR_NOT_FOUND)
                fs.rmdir("/dir")

            self.assertTrue(fake.closed)
            with self.assertRaises(morze.MorzeError):
                fs.read_file("/dir/a.bin")

    def test_fs_open_anchor_uses_native(self) -> None:
        with mock.patch("morze.client._native_mod", _FakeNativeMod):
            with morze.FsClient.open_anchor("/tmp/fake-anchor.json") as fs:
                self.assertIsNotNone(fs._native_client)
                self.assertEqual(fs.listdir("/"), [])

    def test_fs_open_anchor_requires_native(self) -> None:
        with mock.patch("morze.client._native_mod", None):
            with self.assertRaises(morze.MorzeError):
                morze.FsClient.open_anchor("/tmp/fake-anchor.json")
            self.assertFalse(morze.rdma_available())
            self.assertFalse(morze.gpu_rdma_available())

    def test_validate_tensor_and_ptr_helpers(self) -> None:
        t = _FakeTensor(ptr=0xDEADBEEF, numel=8, element_size=4, is_cuda=True)
        self.assertEqual(_validate_tensor(t), (0xDEADBEEF, 32))
        empty = _FakeTensor(ptr=0, numel=0, element_size=4, is_cuda=True)
        self.assertEqual(_validate_tensor(empty), (0, 0))
        with self.assertRaises(TypeError):
            _validate_tensor(object())
        with self.assertRaises(ValueError):
            _validate_tensor(_FakeTensor(is_cuda=False))
        with self.assertRaises(ValueError):
            _validate_tensor(_FakeTensor(contiguous=False))
        with self.assertRaises(ValueError):
            _validate_tensor(_FakeTensor(ptr=0, numel=4, element_size=4, is_cuda=True))

        self.assertEqual(_validate_ptr(0x2000, 64), (0x2000, 64))
        self.assertEqual(_validate_ptr(0, 0), (0, 0))
        with self.assertRaises(ValueError):
            _validate_ptr(0, 16)
        with self.assertRaises(ValueError):
            _validate_ptr(0x1000, -1)
        self.assertEqual(_validate_evict_ptr(0x1000), 0x1000)
        with self.assertRaises(ValueError):
            _validate_evict_ptr(0)
        with self.assertRaises(ValueError):
            _validate_evict_ptr(-1)
        self.assertIsNone(_resolve_stream(None))
        self.assertEqual(_resolve_stream(42), 42)
        self.assertEqual(_resolve_stream(_FakeStream(99)), 99)

    def test_gpu_snode_client_evict_and_ops(self) -> None:
        class _FakeNativeGpuSnodeClient:
            def __init__(self) -> None:
                self.evicted: list[int] = []
                self.closed = False

            def close(self) -> None:
                self.closed = True

            def get_into_ptr(self, pool_id, chunk_lo, chunk_hi, rep_n, rep_w, dev_ptr, length, stream):
                return length

            def get_range_into_ptr(self, pool_id, chunk_lo, chunk_hi, offset, req_len, rep_n, rep_w, dev_ptr, length, stream):
                return req_len

            def put_from_ptr(self, pool_id, chunk_lo, chunk_hi, rep_n, rep_w, dev_ptr, length, stream):
                return rep_w

            def append_from_ptr(self, pool_id, chunk_lo, chunk_hi, offset, rep_n, rep_w, dev_ptr, length, stream):
                return offset + length

            def evict_ptr(self, dev_ptr: int) -> int:
                self.evicted.append(dev_ptr)
                return 2 if dev_ptr == 0x5000 else 0

        nc = _FakeNativeGpuSnodeClient()
        with morze.GpuSnodeClient(_native_client=nc) as gs:
            self.assertEqual(gs.get_into_ptr(1, 2, 3, 3, 2, 0x5000, 64), 64)
            self.assertEqual(gs.get_range_into_ptr(1, 2, 3, 8, 16, 3, 2, 0x5000, 64), 16)
            self.assertEqual(gs.put_from_ptr(1, 2, 3, 3, 2, 0x5000, 64), 2)
            self.assertEqual(gs.append_from_ptr(1, 2, 3, 64, 3, 2, 0x5000, 32), 96)
            self.assertEqual(gs.evict_ptr(0x5000), 2)
            self.assertEqual(gs.evict_ptr(0x6000), 0)
            with self.assertRaises(ValueError):
                gs.evict_ptr(0)
        self.assertTrue(nc.closed)
        self.assertEqual(gs.evict_ptr(0x5000), 0)

    def test_gpu_evict_ptr_and_evict_tensor(self) -> None:
        class _FakeNativeGpuClient:
            def __init__(self) -> None:
                self.evicted: list[int] = []
                self.closed = False

            def close(self) -> None:
                self.closed = True

            def evict_ptr(self, dev_ptr: int) -> int:
                self.evicted.append(dev_ptr)
                return 1 if dev_ptr == 0x5000 else 0

        nc = _FakeNativeGpuClient()
        gpu = morze.GpuFsClient(_native_client=nc)
        self.assertEqual(gpu.evict_ptr(0x5000), 1)
        self.assertEqual(gpu.evict_ptr(0x6000), 0)
        self.assertEqual(nc.evicted, [0x5000, 0x6000])

        with self.assertRaises(ValueError):
            gpu.evict_ptr(0)

        t_empty = _FakeTensor(ptr=0, numel=0, element_size=4, is_cuda=True)
        self.assertEqual(gpu.evict_tensor(t_empty), 0)

        t = _FakeTensor(ptr=0x5000, numel=8, element_size=4, is_cuda=True)
        self.assertEqual(gpu.evict_tensor(t), 1)
        self.assertEqual(nc.evicted[-1], 0x5000)

        gpu.close()
        self.assertEqual(gpu.evict_ptr(0x5000), 0)

    def test_gpu_tensor_gc_auto_evicts_deduplicated(self) -> None:
        class _FakeNativeGpuClient:
            def __init__(self) -> None:
                self.evicted: list[int] = []
                self.closed = False

            def close(self) -> None:
                self.closed = True

            def read_into_ptr(self, path, offset, length, dev_ptr, stream=None) -> int:
                return length

            def write_from_ptr(self, path, dev_ptr, length, stream=None) -> int:
                return length

            def append_from_ptr(self, path, dev_ptr, length, stream=None) -> int:
                return length

            def evict_ptr(self, dev_ptr: int) -> int:
                self.evicted.append(dev_ptr)
                return 1

        nc = _FakeNativeGpuClient()
        gpu = morze.GpuFsClient(_native_client=nc)

        t = _FakeTensor(ptr=0x7000, numel=16, element_size=4, is_cuda=True)
        gpu.read_into_tensor("/a.bin", t)
        gpu.write_from_tensor("/b.bin", t)
        gpu.append_from_tensor("/c.bin", t)
        self.assertEqual(nc.evicted, [])

        del t
        gc.collect()
        self.assertEqual(nc.evicted, [0x7000])

        t_r = _FakeTensor(ptr=0x8000, numel=4, element_size=4, is_cuda=True)
        t_w = _FakeTensor(ptr=0x9000, numel=8, element_size=4, is_cuda=True)
        t_a = _FakeTensor(ptr=0xA000, numel=12, element_size=4, is_cuda=True)
        gpu.read_into_tensor("/r.bin", t_r)
        gpu.write_from_tensor("/w.bin", t_w)
        gpu.append_from_tensor("/a.bin", t_a)
        del t_r, t_w, t_a
        gc.collect()
        self.assertEqual(set(nc.evicted), {0x7000, 0x8000, 0x9000, 0xA000})

        # Closing client before GC does not raise.
        t_late = _FakeTensor(ptr=0xC000, numel=4, element_size=4, is_cuda=True)
        gpu.read_into_tensor("/late.bin", t_late)
        gpu.close()
        del t_late
        gc.collect()

    def test_gpu_tensor_finalizer_evicts_on_transfer_error(self) -> None:
        class _FailingNativeGpuClient:
            def __init__(self) -> None:
                self.evicted: list[int] = []

            def close(self) -> None:
                pass

            def read_into_ptr(self, path, offset, length, dev_ptr, stream=None) -> int:
                raise RuntimeError("injected read error")

            def write_from_ptr(self, path, dev_ptr, length, stream=None) -> int:
                raise RuntimeError("injected write error")

            def append_from_ptr(self, path, dev_ptr, length, stream=None) -> int:
                raise RuntimeError("injected append error")

            def evict_ptr(self, dev_ptr: int) -> int:
                self.evicted.append(dev_ptr)
                return 1

        nc = _FailingNativeGpuClient()
        gpu = morze.GpuFsClient(_native_client=nc)

        t_r = _FakeTensor(ptr=0xC000, numel=4, element_size=4, is_cuda=True)
        t_w = _FakeTensor(ptr=0xD000, numel=4, element_size=4, is_cuda=True)
        t_a = _FakeTensor(ptr=0xE000, numel=4, element_size=4, is_cuda=True)

        with self.assertRaises(RuntimeError):
            gpu.read_into_tensor("/r.bin", t_r)
        with self.assertRaises(RuntimeError):
            gpu.write_from_tensor("/w.bin", t_w)
        with self.assertRaises(RuntimeError):
            gpu.append_from_tensor("/a.bin", t_a)

        del t_r, t_w, t_a
        gc.collect()
        self.assertEqual(set(nc.evicted), {0xC000, 0xD000, 0xE000})

    def test_pytorch_save_and_load_state_dict_and_evict(self) -> None:
        class _FakeCkptFs:
            def __init__(self) -> None:
                self.dirs: set[str] = set()
                self.files: dict[str, bytearray] = {}
                self.mkdir_calls: list[str] = []

            def mkdir(self, path: str) -> int:
                self.mkdir_calls.append(path)
                if path in self.dirs:
                    raise morze.MorzeError(
                        "already exists", code=MORZE_ERR_ALREADY_EXISTS
                    )
                self.dirs.add(path)
                return 1

            def create(self, path: str, data: bytes | None = None) -> int:
                self.files[path] = bytearray(data or b"")
                return 2

            def write_append(self, path: str, data: bytes) -> int:
                buf = self.files.setdefault(path, bytearray())
                buf.extend(data)
                return len(buf)

            def read_file(self, path: str) -> bytes:
                return bytes(self.files[path])

            def stat(self, path: str) -> dict[str, int]:
                return {"size": len(self.files[path])}

        class _FakeCkptGpuFs:
            def __init__(self, backing_fs: _FakeCkptFs) -> None:
                self._fs = backing_fs
                self.append_calls: list[tuple[str, _FakeTensor, object]] = []
                self.read_calls: list[tuple[str, _FakeTensor, int, object]] = []
                self.evicted: list[int] = []

            def append_from_tensor(self, path: str, tensor: _FakeTensor, stream: object = None) -> int:
                self.append_calls.append((path, tensor, stream))
                nbytes = tensor.numel() * tensor.element_size()
                buf = self._fs.files.setdefault(path, bytearray())
                buf.extend(tensor._data[:nbytes])
                return len(buf)

            def read_into_tensor(self, path: str, tensor: _FakeTensor, offset: int = 0, stream: object = None) -> int:
                self.read_calls.append((path, tensor, offset, stream))
                nbytes = tensor.numel() * tensor.element_size()
                src = self._fs.files[path][offset : offset + nbytes]
                tensor._data[: len(src)] = src
                return len(src)

            def evict_ptr(self, dev_ptr: int) -> int:
                self.evicted.append(dev_ptr)
                return 1

        fs = _FakeCkptFs()
        gpu_fs = _FakeCkptGpuFs(fs)
        stream = _FakeStream(123)
        w_bytes = bytes((i * 37 + 13) % 256 for i in range(48))
        b_bytes = bytes((i * 53 + 7) % 256 for i in range(6))
        t_w = _FakeTensor(
            ptr=0x1000,
            numel=12,
            element_size=4,
            dtype="torch.float32",
            shape=(3, 4),
            data=w_bytes,
        )
        t_b = _FakeTensor(
            ptr=0x2000,
            numel=3,
            element_size=2,
            dtype="torch.float16",
            shape=(3,),
            data=b_bytes,
        )
        state = {"layer.weight": t_w, "layer.bias": t_b}

        manifest = save_state_dict(
            fs, gpu_fs, pathlib.Path("/ckpt/run1/"), state, stream=stream, evict_after=True
        )
        self.assertEqual(manifest["format"], FORMAT_V1)
        self.assertEqual(fs.mkdir_calls, ["/ckpt", "/ckpt/run1"])
        self.assertEqual(bytes(fs.files["/ckpt/run1/weights.bin"]), w_bytes + b_bytes)
        self.assertEqual(json.loads(fs.files["/ckpt/run1/manifest.json"].decode("utf-8")), manifest)
        self.assertEqual(gpu_fs.evicted, [0x1000, 0x2000])

        gpu_fs.evicted.clear()
        self.assertEqual(evict_state_dict(gpu_fs, {"a": t_w, "dup": t_w, "b": t_b}), 2)
        self.assertEqual(gpu_fs.evicted, [0x1000, 0x2000])

        gpu_fs.read_calls.clear()
        gpu_fs.evicted.clear()
        dst_w = _FakeTensor(ptr=0x3000, numel=12, element_size=4, dtype="torch.float32", shape=(3, 4))
        dst_b = _FakeTensor(ptr=0x4000, numel=3, element_size=2, dtype="torch.float16", shape=(3,))
        loaded = load_state_dict(
            fs,
            gpu_fs,
            pathlib.Path("/ckpt/run1"),
            {"layer.weight": dst_w, "layer.bias": dst_b},
            stream=stream,
            evict_after=True,
        )
        self.assertEqual(loaded, 54)
        self.assertEqual(bytes(dst_w._data), w_bytes)
        self.assertEqual(bytes(dst_b._data), b_bytes)
        self.assertEqual(gpu_fs.evicted, [0x3000, 0x4000])

        # Mismatched keys/dtype/shape fail before any RDMA read.
        gpu_fs.read_calls.clear()
        with self.assertRaises(ValueError):
            load_state_dict(
                fs,
                gpu_fs,
                "/ckpt/run1",
                {
                    "layer.weight": _FakeTensor(ptr=0x3000, numel=12, element_size=4, dtype="torch.int32", shape=(3, 4)),
                    "layer.bias": dst_b,
                },
            )
        with self.assertRaises(ValueError):
            load_state_dict(fs, gpu_fs, "/ckpt/run1", {"layer.weight": dst_w})
        self.assertEqual(gpu_fs.read_calls, [])

        # Out-of-bounds manifest range fails before any RDMA read.
        bad_manifest = {
            "format": FORMAT_V1,
            "tensors": {
                "layer.weight": {"dtype": "torch.float32", "shape": [3, 4], "offset": 40, "nbytes": 48},
                "layer.bias": {"dtype": "torch.float16", "shape": [3], "offset": 48, "nbytes": 6},
            },
        }
        fs.files["/ckpt/run1/manifest.json"] = bytearray(json.dumps(bad_manifest).encode("utf-8"))
        with self.assertRaises(ValueError):
            load_state_dict(fs, gpu_fs, "/ckpt/run1", {"layer.weight": dst_w, "layer.bias": dst_b})
        self.assertEqual(gpu_fs.read_calls, [])

        # evict_state_dict failure during finally must not mask active transfer error.
        class _FailBothGpuFs(_FakeCkptGpuFs):
            def append_from_tensor(self, path: str, tensor: _FakeTensor, stream: object = None) -> int:
                raise RuntimeError("primary transfer boom")

            def evict_ptr(self, dev_ptr: int) -> int:
                raise RuntimeError("secondary evict boom")

        with self.assertWarns(RuntimeWarning):
            with self.assertRaisesRegex(RuntimeError, "primary transfer boom"):
                save_state_dict(fs, _FailBothGpuFs(fs), "/ckpt/fail", state, evict_after=True)

    def test_gpu_finalizer_aba_guard_detach_and_hash_collision(self) -> None:
        class _FakeNativeGpuClient:
            def __init__(self) -> None:
                self.evicted: list[int] = []
                self.closed = False

            def close(self) -> None:
                self.closed = True

            def read_into_ptr(self, path, offset, length, dev_ptr, stream=None) -> int:
                return length

            def write_from_ptr(self, path, dev_ptr, length, stream=None) -> int:
                return length

            def append_from_ptr(self, path, dev_ptr, length, stream=None) -> int:
                return length

            def evict_ptr(self, dev_ptr: int) -> int:
                self.evicted.append(dev_ptr)
                return 1

        # (a) ABA sequence: t1 evicted, t2 reuses same dev_ptr, t1 GC'd -> t2 NOT evicted.
        nc = _FakeNativeGpuClient()
        gpu = morze.GpuFsClient(_native_client=nc)
        t1 = _FakeTensor(ptr=0xBEEF00, numel=8, element_size=4, is_cuda=True)
        gpu.write_from_tensor("/t1.bin", t1)
        self.assertEqual(gpu.evict_ptr(0xBEEF00), 1)
        self.assertEqual(nc.evicted, [0xBEEF00])

        t2 = _FakeTensor(ptr=0xBEEF00, numel=8, element_size=4, is_cuda=True)
        gpu.write_from_tensor("/t2.bin", t2)
        del t1
        gc.collect()
        # Still only the single explicit eviction of t1; t2 must remain live.
        self.assertEqual(nc.evicted, [0xBEEF00])

        # (b) close() detaches all pending finalizers.
        gpu.close()
        self.assertEqual(len(gpu._tensor_finalizers), 0)
        del t2
        gc.collect()
        self.assertEqual(nc.evicted, [0xBEEF00])

        # (c) Hash-colliding tensors whose __eq__ raises (like PyTorch Tensor) work cleanly.
        class _CollidingEqTensor(_FakeTensor):
            def __hash__(self) -> int:
                return 42

            def __eq__(self, other: object) -> bool:
                raise RuntimeError("Boolean value of Tensor with more than one value is ambiguous")

        nc2 = _FakeNativeGpuClient()
        gpu2 = morze.GpuFsClient(_native_client=nc2)
        c1 = _CollidingEqTensor(ptr=0xA100, numel=4, element_size=4, is_cuda=True)
        c2 = _CollidingEqTensor(ptr=0xA200, numel=4, element_size=4, is_cuda=True)
        gpu2.write_from_tensor("/c1.bin", c1)
        gpu2.write_from_tensor("/c2.bin", c2)
        del c1, c2
        gc.collect()
        self.assertEqual(set(nc2.evicted), {0xA100, 0xA200})

        # (d) untyped_storage() view safety: dropping view does not evict while storage lives.
        class _Storage:
            pass

        class _ViewTensor(_FakeTensor):
            def __init__(self, storage: _Storage, ptr: int) -> None:
                super().__init__(ptr=ptr, numel=4, element_size=4, is_cuda=True)
                self._storage = storage

            def untyped_storage(self) -> _Storage:
                return self._storage

        nc3 = _FakeNativeGpuClient()
        gpu3 = morze.GpuFsClient(_native_client=nc3)
        stor = _Storage()
        v1 = _ViewTensor(stor, 0xD100)
        gpu3.write_from_tensor("/v1.bin", v1)
        del v1
        gc.collect()
        self.assertEqual(nc3.evicted, [])
        del stor
        gc.collect()
        self.assertEqual(nc3.evicted, [0xD100])

    def test_error_codes_and_negative_arg_validation(self) -> None:
        from morze.client import MORZE_ERR_INTERNAL, MORZE_ERR_INVALID_ARG

        class _ErrNativeMod(_FakeNativeMod):
            class MorzeInvalidArgError(_FakeNativeError):
                pass

            class MorzeInternalError(_FakeNativeError):
                pass

        with mock.patch("morze.client._native_mod", _ErrNativeMod):
            self.assertEqual(
                _native_error_to_morze(_ErrNativeMod.MorzeInvalidArgError("bad")).code,
                MORZE_ERR_INVALID_ARG,
            )
            self.assertEqual(
                _native_error_to_morze(_ErrNativeMod.MorzeInternalError("boom")).code,
                MORZE_ERR_INTERNAL,
            )

        with self.assertRaises(ValueError):
            _validate_ptr(-1, 16)
        with self.assertRaises(ValueError):
            _resolve_stream(-5)
        with self.assertRaises(ValueError):
            morze.FsClient(_native_client=_FakeNativeFsClient()).enable_rdma(
                "mlx5_0", threshold_bytes=-1
            )

        # GPU pointer validation rejects null/negative/overflow while allowing large buffers.
        self.assertEqual(_validate_ptr(0x1000, 64 * 1024 * 1024 + 1), (0x1000, 64 * 1024 * 1024 + 1))
        self.assertEqual(
            _validate_ptr(0x1000, 32 * 1024 * 1024 * 1024),
            (0x1000, 32 * 1024 * 1024 * 1024),
        )
        with self.assertRaises(ValueError):
            _validate_ptr((1 << 64) - 8, 16)

        self.assertTrue(morze.using_pyo3(), "PyO3 _native extension failed to load")
        native = morze.client._native_mod
        self.assertEqual(int(native.MAX_GPU_STAGE_BYTES), 64 * 1024 * 1024)
        self.assertFalse(hasattr(native, "MAX_GPU_TRANSFER_BYTES"))
        with self.assertRaises(native.MorzeIoError):
            native.NativeFsClient.open_anchor("/nonexistent/morze-anchor.json")
        with self.assertRaises(native.MorzeInvalidArgError):
            native.NativeGpuFsClient.open_anchor("/nonexistent/morze-anchor.json", mode=99)
        with self.assertRaises(native.MorzeInvalidArgError):
            native.NativeGpuSnodeClient.open_anchor("/nonexistent/morze-anchor.json", mode=99)


if __name__ == "__main__":
    unittest.main()
