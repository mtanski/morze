"""Unit tests for the Morze Python client (PyO3 native backend and ctypes fallback)."""

from __future__ import annotations

import ctypes
import os
import pathlib
import py_compile
import tempfile
import unittest
from unittest import mock

import morze
from morze import _ffi
from morze.client import (
    _as_u8_ptr,
    _as_writable_u8_ptr,
    _encode_path,
    _fspath_str,
)
from morze.gpu import _resolve_stream, _validate_ptr, _validate_tensor
from morze.pytorch import FORMAT_V1, load_state_dict, save_state_dict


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
        self.next_inode = 2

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

    def write_append(self, path: str, data: object) -> int:
        buf = self.files[path]
        buf.extend(memoryview(data).tobytes())  # type: ignore[arg-type]
        return len(buf)

    def read_file(self, path: str) -> bytes:
        return bytes(self.files[path])

    def read_range(self, path: str, offset: int, length: int) -> bytes:
        return bytes(self.files[path][offset : offset + length])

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


class _FakeNativeMod:
    MorzeError = _FakeNativeError
    MorzeNotFoundError = _FakeNativeNotFoundError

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
            "SnodeClient",
            "GpuFsClient",
            "GpuRdmaMode",
            "MorzeError",
            "rdma_available",
            "gpu_rdma_available",
        }
        self.assertTrue(expected.issubset(set(morze.__all__)))
        for name in expected:
            self.assertTrue(hasattr(morze, name), f"missing export: {name}")

    def test_py_compile_all_sources(self) -> None:
        pkg_root = pathlib.Path(__file__).resolve().parents[1]
        py_files = sorted(pkg_root.rglob("*.py"))
        self.assertGreaterEqual(len(py_files), 6)
        for path in py_files:
            py_compile.compile(str(path), doraise=True)

    def test_gpu_rdma_mode_values(self) -> None:
        self.assertEqual(int(morze.GpuRdmaMode.STRICT), 0)
        self.assertEqual(int(morze.GpuRdmaMode.ALLOW_HOST_STAGING), 1)
        self.assertEqual(morze.GpuRdmaMode(0), morze.GpuRdmaMode.STRICT)
        self.assertEqual(morze.GpuRdmaMode(1), morze.GpuRdmaMode.ALLOW_HOST_STAGING)

    def test_pathlike_helpers(self) -> None:
        p = pathlib.Path("/tmp/morze/anchor.json")
        self.assertEqual(_fspath_str(p, "anchor_path"), str(p))
        self.assertEqual(_encode_path(p, "path"), str(p).encode("utf-8"))
        self.assertEqual(_encode_path("/a/b", "path"), b"/a/b")
        with self.assertRaises(ValueError):
            _encode_path("/bad\x00path", "path")
        with self.assertRaises(TypeError):
            _encode_path(_BytesPathLike(), "path")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            _encode_path(123, "path")  # type: ignore[arg-type]

    def test_buffer_helpers(self) -> None:
        # bytes with embedded NUL
        raw_bytes = b"a\x00bc"
        ptr, length, _keep = _as_u8_ptr(raw_bytes)
        self.assertEqual(length, 4)
        self.assertEqual(ctypes.string_at(ptr, length), raw_bytes)

        # writable bytearray zero-copy
        ba = bytearray(b"hello")
        ptr, length, keep = _as_u8_ptr(ba)
        self.assertEqual(length, 5)
        self.assertEqual(ctypes.string_at(ptr, length), b"hello")
        ba[0] = ord("H")
        self.assertEqual(ctypes.string_at(ptr, length), b"Hello")
        del keep

        # contiguous memoryview
        mv = memoryview(ba)
        ptr, length, keep = _as_u8_ptr(mv)
        self.assertEqual(length, 5)
        self.assertEqual(ctypes.string_at(ptr, length), b"Hello")
        del keep

        # non-contiguous memoryview fallback
        nc = memoryview(bytearray(b"a0b1c2"))[::2]
        self.assertFalse(nc.c_contiguous)
        ptr, length, _keep = _as_u8_ptr(nc)
        self.assertEqual(length, 3)
        self.assertEqual(ctypes.string_at(ptr, length), b"abc")

        # empty buffer
        ptr, length, _keep = _as_u8_ptr(b"")
        self.assertEqual(length, 0)
        self.assertIsNotNone(ptr)

        # writable buffer helper
        dst = bytearray(4)
        wptr, wlen, _wkeep = _as_writable_u8_ptr(dst)
        self.assertEqual(wlen, 4)
        ctypes.memmove(wptr, b"WXYZ", 4)
        self.assertEqual(bytes(dst), b"WXYZ")
        with self.assertRaises(TypeError):
            _as_writable_u8_ptr(b"readonly")
        with self.assertRaises(BufferError):
            _as_writable_u8_ptr(nc)

    def test_fs_open_rejects_invalid_mode(self) -> None:
        fs = morze.FsClient(handle=1, lib=_ffi.load_library() if _ffi.library_available() else None)
        # Prevent __del__ from passing fake handle 1 into morze_fs_close.
        fs._handle = None
        with self.assertRaises(ValueError):
            fs.open("/foo", mode="r+")

    def test_fs_client_native_backend_operations(self) -> None:
        fake = _FakeNativeFsClient()
        with mock.patch("morze.client._native_mod", _FakeNativeMod):
            fs = morze.FsClient(0, _native_client=fake)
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

                # ctypes-only methods raise MorzeError cleanly.
                with self.assertRaises(morze.MorzeError):
                    fs.fsck()

                fs.unlink("/dir/a.bin")
                with self.assertRaises(morze.MorzeError) as ctx:
                    fs.unlink("/dir/a.bin")
                self.assertEqual(ctx.exception.code, _ffi.MORZE_ERR_NOT_FOUND)
                fs.rmdir("/dir")

            self.assertTrue(fake.closed)
            with self.assertRaises(morze.MorzeError):
                fs.read_file("/dir/a.bin")

    def test_fs_open_anchor_prefers_native(self) -> None:
        with mock.patch("morze.client._native_mod", _FakeNativeMod):
            with morze.FsClient.open_anchor("/tmp/fake-anchor.json") as fs:
                self.assertIsNotNone(fs._native_client)
                self.assertEqual(fs.listdir("/"), [])

    def test_fs_ctypes_listdir_and_readdir_return_str_list(self) -> None:
        class _FakeLib:
            def morze_fs_readdir_json(
                self, handle: int, path: bytes, out_ptr: object
            ) -> int:
                return _ffi.MORZE_OK

        fs = morze.FsClient(handle=1, lib=_FakeLib())  # type: ignore[arg-type]
        fs._handle = 1
        try:
            with mock.patch(
                "morze.client.take_bytes",
                return_value=b'[["a.bin", 2], ["b.bin", 3]]',
            ):
                self.assertEqual(fs.listdir("/dir"), ["a.bin", "b.bin"])
                self.assertEqual(fs.readdir("/dir"), ["a.bin", "b.bin"])
            with mock.patch(
                "morze.client.take_bytes",
                return_value=b'["x", "y"]',
            ):
                self.assertEqual(fs.listdir("/dir"), ["x", "y"])
                self.assertEqual(fs.readdir("/dir"), ["x", "y"])
        finally:
            fs._handle = None

    def test_validate_tensor_valid(self) -> None:
        t = _FakeTensor(ptr=0xDEADBEEF, numel=8, element_size=4, is_cuda=True)
        self.assertEqual(_validate_tensor(t), (0xDEADBEEF, 32))

    def test_validate_tensor_empty_allows_null_ptr(self) -> None:
        t = _FakeTensor(ptr=0, numel=0, element_size=4, is_cuda=True)
        self.assertEqual(_validate_tensor(t), (0, 0))

    def test_validate_tensor_rejects_missing_attrs(self) -> None:
        with self.assertRaises(TypeError):
            _validate_tensor(object())

    def test_validate_tensor_rejects_cpu_tensor(self) -> None:
        t = _FakeTensor(is_cuda=False)
        with self.assertRaises(ValueError):
            _validate_tensor(t)

    def test_validate_tensor_rejects_non_contiguous(self) -> None:
        t = _FakeTensor(contiguous=False)
        with self.assertRaises(ValueError):
            _validate_tensor(t)

    def test_validate_tensor_rejects_null_nonempty_ptr(self) -> None:
        t = _FakeTensor(ptr=0, numel=4, element_size=4, is_cuda=True)
        with self.assertRaises(ValueError):
            _validate_tensor(t)

    def test_validate_ptr_and_stream(self) -> None:
        self.assertEqual(_validate_ptr(0x2000, 64), (0x2000, 64))
        self.assertEqual(_validate_ptr(0, 0), (0, 0))
        with self.assertRaises(ValueError):
            _validate_ptr(0, 16)
        with self.assertRaises(ValueError):
            _validate_ptr(0x1000, -1)
        self.assertIsNone(_resolve_stream(None))
        self.assertEqual(_resolve_stream(42), 42)
        self.assertEqual(_resolve_stream(_FakeStream(99)), 99)

    def test_gpu_open_anchor_error_paths(self) -> None:
        if not _ffi.library_available():
            self.skipTest("libmorze_ffi.so is not built")

        # Missing anchor file cleanly raises MorzeError.
        missing = pathlib.Path("/nonexistent/morze_missing_anchor.json")
        with self.assertRaises(morze.MorzeError):
            morze.GpuFsClient.open_anchor(missing)

        # Invalid anchor JSON calls morze_gpu_fs_open(json, rdma_dev, mode) and
        # cleanly raises MorzeError instead of AttributeError or crashing.
        with tempfile.TemporaryDirectory() as tmp:
            bad_anchor = pathlib.Path(tmp) / "bad_anchor.json"
            bad_anchor.write_text("{not valid json", encoding="utf-8")
            with self.assertRaises(morze.MorzeError):
                morze.GpuFsClient.open_anchor(
                    bad_anchor,
                    rdma_dev=None,
                    mode=morze.GpuRdmaMode.STRICT,
                )
            with self.assertRaises(morze.MorzeError):
                morze.GpuFsClient.open_anchor(
                    str(bad_anchor),
                    rdma_dev="mlx5_0",
                    mode=morze.GpuRdmaMode.ALLOW_HOST_STAGING,
                )

    def test_release_lib_exports_all_rdma_and_gpu_symbols(self) -> None:
        if not _ffi.library_available():
            self.skipTest("libmorze_ffi.so is not built")
        lib = _ffi.load_library()
        required_symbols = (
            "morze_rdma_available",
            "morze_gpu_rdma_available",
            "morze_fs_enable_rdma",
            "morze_snode_enable_rdma",
            "morze_gpu_fs_open",
            "morze_gpu_fs_free",
            "morze_gpu_fs_read_into_ptr",
            "morze_gpu_fs_write_from_ptr",
            "morze_gpu_fs_append_from_ptr",
        )
        for sym in required_symbols:
            self.assertTrue(
                hasattr(lib, sym),
                f"libmorze_ffi.so is missing expected symbol: {sym}",
            )

    def test_ffi_capability_queries_when_library_present(self) -> None:
        if not _ffi.library_available():
            self.skipTest("libmorze_ffi.so is not built")
        lib = _ffi.load_library()
        self.assertIsInstance(morze.rdma_available(), bool)
        self.assertIsInstance(morze.gpu_rdma_available(), bool)
        # Verify morze_last_error is callable and returns a string.
        self.assertIsInstance(_ffi.last_error(lib), str)

    def test_gpu_append_from_tensor_wraps_append_from_ptr(self) -> None:
        gpu = morze.GpuFsClient(handle=1, lib=object())  # type: ignore[arg-type]
        gpu._handle = None
        tensor = _FakeTensor(ptr=0x4000, numel=10, element_size=2, is_cuda=True)
        with mock.patch.object(gpu, "append_from_ptr", return_value=20) as m:
            res = gpu.append_from_tensor("/ckpt/weights.bin", tensor, stream=7)
        self.assertEqual(res, 20)
        m.assert_called_once_with("/ckpt/weights.bin", 0x4000, 20, stream=7)

    def test_pytorch_save_and_load_state_dict(self) -> None:
        import json

        class _FakeCkptFs:
            def __init__(self) -> None:
                self.dirs: set[str] = set()
                self.files: dict[str, bytearray] = {}
                self.mkdir_calls: list[str] = []

            def mkdir(self, path: str) -> int:
                self.mkdir_calls.append(path)
                if path in self.dirs:
                    raise morze.MorzeError(
                        "already exists", code=_ffi.MORZE_ERR_ALREADY_EXISTS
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

        class _FakeCkptGpuFs:
            def __init__(self, backing_fs: _FakeCkptFs) -> None:
                self._fs = backing_fs
                self.append_calls: list[tuple[str, _FakeTensor, object]] = []
                self.read_calls: list[tuple[str, _FakeTensor, int, object]] = []

            def append_from_tensor(
                self, path: str, tensor: _FakeTensor, stream: object = None
            ) -> int:
                self.append_calls.append((path, tensor, stream))
                nbytes = tensor.numel() * tensor.element_size()
                buf = self._fs.files.setdefault(path, bytearray())
                buf.extend(tensor._data[:nbytes])
                return len(buf)

            def read_into_tensor(
                self,
                path: str,
                tensor: _FakeTensor,
                offset: int = 0,
                stream: object = None,
            ) -> int:
                self.read_calls.append((path, tensor, offset, stream))
                nbytes = tensor.numel() * tensor.element_size()
                src = self._fs.files[path][offset : offset + nbytes]
                tensor._data[: len(src)] = src
                return len(src)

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
            fs, gpu_fs, pathlib.Path("/ckpt/run1/"), state, stream=stream
        )
        self.assertEqual(manifest["format"], FORMAT_V1)
        self.assertEqual(fs.mkdir_calls, ["/ckpt", "/ckpt/run1"])
        self.assertIn("/ckpt/run1/weights.bin", fs.files)
        self.assertEqual(bytes(fs.files["/ckpt/run1/weights.bin"]), w_bytes + b_bytes)
        stored_manifest = json.loads(
            fs.files["/ckpt/run1/manifest.json"].decode("utf-8")
        )
        self.assertEqual(stored_manifest, manifest)
        self.assertEqual(
            manifest["tensors"],
            {
                "layer.weight": {
                    "dtype": "torch.float32",
                    "shape": [3, 4],
                    "offset": 0,
                    "nbytes": 48,
                },
                "layer.bias": {
                    "dtype": "torch.float16",
                    "shape": [3],
                    "offset": 48,
                    "nbytes": 6,
                },
            },
        )
        self.assertEqual(
            gpu_fs.append_calls,
            [
                ("/ckpt/run1/weights.bin", t_w, stream),
                ("/ckpt/run1/weights.bin", t_b, stream),
            ],
        )

        # Save again into an existing dir ignores already-exists.
        save_state_dict(fs, gpu_fs, "/ckpt/run1", state, stream=stream)

        # Load back directly into live GPU target tensors and verify byte-for-byte.
        gpu_fs.read_calls.clear()
        dst_w = _FakeTensor(
            ptr=0x3000,
            numel=12,
            element_size=4,
            dtype="torch.float32",
            shape=(3, 4),
        )
        dst_b = _FakeTensor(
            ptr=0x4000,
            numel=3,
            element_size=2,
            dtype="torch.float16",
            shape=(3,),
        )
        loaded = load_state_dict(
            fs,
            gpu_fs,
            pathlib.Path("/ckpt/run1"),
            {"layer.weight": dst_w, "layer.bias": dst_b},
            stream=stream,
        )
        self.assertEqual(loaded, 54)
        self.assertEqual(bytes(dst_w._data), w_bytes)
        self.assertEqual(bytes(dst_b._data), b_bytes)
        self.assertEqual(
            gpu_fs.read_calls,
            [
                ("/ckpt/run1/weights.bin", dst_w, 0, stream),
                ("/ckpt/run1/weights.bin", dst_b, 48, stream),
            ],
        )

        # Negative test: corrupting a single byte in weights.bin fails byte equality.
        fs.files["/ckpt/run1/weights.bin"][10] ^= 0xFF
        dst_w_bad = _FakeTensor(
            ptr=0x5000,
            numel=12,
            element_size=4,
            dtype="torch.float32",
            shape=(3, 4),
        )
        dst_b_bad = _FakeTensor(
            ptr=0x6000,
            numel=3,
            element_size=2,
            dtype="torch.float16",
            shape=(3,),
        )
        load_state_dict(
            fs,
            gpu_fs,
            "/ckpt/run1",
            {"layer.weight": dst_w_bad, "layer.bias": dst_b_bad},
            stream=stream,
        )
        self.assertNotEqual(bytes(dst_w_bad._data), w_bytes)
        self.assertEqual(bytes(dst_b_bad._data), b_bytes)
        # Restore the byte before subsequent checks.
        fs.files["/ckpt/run1/weights.bin"][10] ^= 0xFF

        # Mismatched dtype, shape, or keys fail before any RDMA read.
        gpu_fs.read_calls.clear()
        with self.assertRaises(ValueError):
            load_state_dict(
                fs,
                gpu_fs,
                "/ckpt/run1",
                {
                    "layer.weight": _FakeTensor(
                        ptr=0x3000,
                        numel=12,
                        element_size=4,
                        dtype="torch.int32",
                        shape=(3, 4),
                    ),
                    "layer.bias": dst_b,
                },
            )
        with self.assertRaises(ValueError):
            load_state_dict(
                fs,
                gpu_fs,
                "/ckpt/run1",
                {
                    "layer.weight": _FakeTensor(
                        ptr=0x3000,
                        numel=12,
                        element_size=4,
                        dtype="torch.float32",
                        shape=(4, 3),
                    ),
                    "layer.bias": dst_b,
                },
            )
        with self.assertRaises(ValueError):
            load_state_dict(fs, gpu_fs, "/ckpt/run1", {"layer.weight": dst_w})
        self.assertEqual(gpu_fs.read_calls, [])

        # Non-CUDA and non-contiguous tensors are rejected clearly.
        with self.assertRaises(ValueError):
            save_state_dict(
                fs,
                gpu_fs,
                "/ckpt/bad_cpu",
                {"w": _FakeTensor(is_cuda=False)},
            )
        with self.assertRaises(ValueError):
            save_state_dict(
                fs,
                gpu_fs,
                "/ckpt/bad_nc",
                {"w": _FakeTensor(contiguous=False)},
            )


if __name__ == "__main__":
    unittest.main()
