"""High-level Python wrappers for Morze FsClient and SnodeClient."""

from __future__ import annotations

import ctypes
import json
import os
from typing import Any, Dict, List, Optional, Tuple, Union

from ._ffi import (
    MORZE_COMMIT_DEFAULT,
    MORZE_ERR_ALREADY_EXISTS,
    MORZE_ERR_INTERNAL,
    MORZE_ERR_IO,
    MORZE_ERR_NOT_FOUND,
    MORZE_ERR_SEALED,
    MORZE_ERR_TIMEOUT,
    MORZE_OK,
    MorzeAppendOpts,
    MorzeBytes,
    MorzeFsckReport,
    MorzeStat,
    last_error,
    load_library,
    take_bytes,
)

PathLikeStr = Union[str, os.PathLike[str]]
BufferLike = Union[bytes, bytearray, memoryview]

try:
    from . import _native as _native_mod  # type: ignore[attr-defined]
except ImportError:
    _native_mod = None


def using_pyo3() -> bool:
    """Return True if the native PyO3 extension (morze._native) is loaded."""
    return _native_mod is not None


class MorzeError(RuntimeError):
    """Exception raised when a Morze FFI call fails."""

    def __init__(self, message: str, code: int = MORZE_ERR_INTERNAL) -> None:
        super().__init__(message)
        self.code = code


def _fspath_str(value: PathLikeStr, label: str = "path") -> str:
    if isinstance(value, os.PathLike):
        value = os.fspath(value)
    if not isinstance(value, str):
        raise TypeError(
            f"{label} must be str or os.PathLike, got {type(value).__name__}"
        )
    if "\x00" in value:
        raise ValueError(f"{label} must not contain NUL bytes")
    return value


def _encode_cstr(value: str, label: str = "string") -> bytes:
    if not isinstance(value, str):
        raise TypeError(f"{label} must be str, got {type(value).__name__}")
    if "\x00" in value:
        raise ValueError(f"{label} must not contain NUL bytes")
    return value.encode("utf-8")


def _encode_path(value: PathLikeStr, label: str = "path") -> bytes:
    return _fspath_str(value, label).encode("utf-8")


def _extract_entry_name(entry: Any) -> str:
    if isinstance(entry, str):
        return entry
    if isinstance(entry, (list, tuple)) and entry:
        return str(entry[0])
    if isinstance(entry, dict) and "name" in entry:
        return str(entry["name"])
    return str(entry)


def _check_status(lib: ctypes.CDLL, code: int, context: str) -> None:
    if code == MORZE_OK:
        return
    msg = last_error(lib) or f"{context} failed with status code {code}"
    raise MorzeError(msg, code=code)


def _native_error_to_morze(exc: BaseException) -> MorzeError:
    """Translate a morze._native exception into MorzeError with status code."""
    code = MORZE_ERR_INTERNAL
    if _native_mod is not None:
        if isinstance(exc, getattr(_native_mod, "MorzeNotFoundError", ())):
            code = MORZE_ERR_NOT_FOUND
        elif isinstance(exc, getattr(_native_mod, "MorzeAlreadyExistsError", ())):
            code = MORZE_ERR_ALREADY_EXISTS
        elif isinstance(exc, getattr(_native_mod, "MorzeSealedError", ())):
            code = MORZE_ERR_SEALED
        elif isinstance(exc, getattr(_native_mod, "MorzeTimeoutError", ())):
            code = MORZE_ERR_TIMEOUT
        elif isinstance(exc, getattr(_native_mod, "MorzeIoError", ())):
            code = MORZE_ERR_IO
    return MorzeError(str(exc), code=code)


def _native_exc_type() -> Tuple[type[BaseException], ...]:
    if _native_mod is None:
        return ()
    return (_native_mod.MorzeError,)


def _as_u8_ptr(data: BufferLike) -> Tuple[Any, int, Any]:
    """Return (POINTER(c_uint8), length, keepalive) without copying when contiguous."""
    mv = memoryview(data)
    length = mv.nbytes
    if length == 0:
        arr = (ctypes.c_uint8 * 1)()
        return arr, 0, arr
    if mv.c_contiguous and not mv.readonly:
        c_buf = (ctypes.c_char * length).from_buffer(mv)
        ptr = ctypes.cast(c_buf, ctypes.POINTER(ctypes.c_uint8))
        return ptr, length, (mv, c_buf)
    if isinstance(data, bytes):
        c_buf = ctypes.c_char_p(data)
        ptr = ctypes.cast(c_buf, ctypes.POINTER(ctypes.c_uint8))
        return ptr, length, (data, c_buf)
    raw = mv.tobytes()
    c_buf = ctypes.c_char_p(raw)
    ptr = ctypes.cast(c_buf, ctypes.POINTER(ctypes.c_uint8))
    return ptr, length, (raw, c_buf)


def _as_writable_u8_ptr(buf: BufferLike) -> Tuple[Any, int, Any]:
    """Return (POINTER(c_uint8), capacity, keepalive) for a writable contiguous buffer."""
    mv = memoryview(buf)
    if mv.readonly:
        raise TypeError("buffer must be writable")
    if not mv.c_contiguous:
        raise BufferError("buffer must be C-contiguous")
    length = mv.nbytes
    if length == 0:
        arr = (ctypes.c_uint8 * 1)()
        return arr, 0, arr
    c_buf = (ctypes.c_char * length).from_buffer(mv)
    ptr = ctypes.cast(c_buf, ctypes.POINTER(ctypes.c_uint8))
    return ptr, length, (mv, c_buf)


def rdma_available() -> bool:
    """Return True if the loaded Morze backend reports RDMA transport support."""
    if _native_mod is not None:
        return bool(_native_mod.rdma_available())
    try:
        lib = load_library()
    except OSError:
        return False
    fn = getattr(lib, "morze_rdma_available", None)
    if fn is None:
        return False
    return bool(fn())


def gpu_rdma_available() -> bool:
    """Return True if the loaded Morze backend reports GPUDirect RDMA support."""
    if _native_mod is not None:
        return bool(_native_mod.gpu_rdma_available())
    try:
        lib = load_library()
    except OSError:
        return False
    fn = getattr(lib, "morze_gpu_rdma_available", None)
    if fn is None:
        return False
    return bool(fn())


class FsClient:
    """Non-thread-safe handle to a Morze filesystem client."""

    def __init__(
        self,
        handle: int,
        lib: Optional[ctypes.CDLL] = None,
        _native_client: Optional[Any] = None,
    ) -> None:
        self._native_client = _native_client
        if _native_client is None and not handle:
            raise ValueError("FsClient handle must be non-null")
        self._lib = (
            lib
            if lib is not None
            else (None if _native_client is not None else load_library())
        )
        self._handle: Optional[int] = handle if _native_client is None else None
        self._closed = False

    @classmethod
    def open_anchor(cls, anchor_path: PathLikeStr) -> "FsClient":
        path_str = _fspath_str(anchor_path, "anchor_path")
        if _native_mod is not None:
            try:
                nc = _native_mod.NativeFsClient.open_anchor(path_str)
            except _native_mod.MorzeError as exc:
                raise _native_error_to_morze(exc) from exc
            return cls(0, _native_client=nc)
        lib = load_library()
        c_path = path_str.encode("utf-8")
        handle = lib.morze_fs_open_anchor(c_path)
        if not handle:
            msg = last_error(lib) or f"morze_fs_open_anchor({anchor_path!r}) failed"
            raise MorzeError(msg)
        return cls(handle, lib=lib)

    @classmethod
    def open_peers(cls, peers_csv: str) -> "FsClient":
        lib = load_library()
        c_peers = _encode_cstr(peers_csv, "peers_csv")
        handle = lib.morze_fs_open_peers(c_peers)
        if not handle:
            msg = last_error(lib) or f"morze_fs_open_peers({peers_csv!r}) failed"
            raise MorzeError(msg)
        return cls(handle, lib=lib)

    def _require_open(self) -> None:
        if self._closed or (self._native_client is None and not self._handle):
            raise MorzeError("FsClient is closed")

    def _require_handle(self) -> int:
        if self._closed or not self._handle:
            if self._native_client is not None:
                raise MorzeError(
                    "operation is not supported by NativeFsClient; use ctypes backend"
                )
            raise MorzeError("FsClient is closed")
        return self._handle

    def close(self) -> None:
        self._closed = True
        if self._native_client is not None:
            nc = self._native_client
            self._native_client = None
            nc.close()
            return
        handle = self._handle
        if handle:
            self._handle = None
            self._lib.morze_fs_close(handle)

    def __enter__(self) -> "FsClient":
        self._require_open()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def enable_rdma(
        self,
        dev_name: str,
        gid_index: int = -1,
        threshold_bytes: int = 16384,
    ) -> None:
        """Enable RDMA transport for data transfers above threshold_bytes."""
        self._require_open()
        if not isinstance(dev_name, str):
            raise TypeError(f"dev_name must be str, got {type(dev_name).__name__}")
        if "\x00" in dev_name:
            raise ValueError("dev_name must not contain NUL bytes")
        if self._native_client is not None:
            tb = int(threshold_bytes)
            try:
                self._native_client.enable_rdma(
                    dev_name,
                    gid_index=int(gid_index),
                    threshold_bytes=tb if tb > 0 else None,
                )
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
            return
        handle = self._require_handle()
        fn = getattr(self._lib, "morze_fs_enable_rdma", None)
        if fn is None:
            raise MorzeError("loaded libmorze_ffi.so does not export morze_fs_enable_rdma")
        c_dev = dev_name.encode("utf-8")
        code = fn(handle, c_dev, int(gid_index), int(threshold_bytes))
        _check_status(self._lib, code, "morze_fs_enable_rdma")

    def init_root(self, meta_pool_id: int) -> None:
        handle = self._require_handle()
        code = self._lib.morze_fs_init_root(handle, int(meta_pool_id))
        _check_status(self._lib, code, "morze_fs_init_root")

    def mkdir(self, path: PathLikeStr) -> int:
        self._require_open()
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return int(self._native_client.mkdir(path_str))
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
        handle = self._require_handle()
        out_inode = ctypes.c_uint64(0)
        code = self._lib.morze_fs_mkdir(
            handle, _encode_path(path, "path"), ctypes.byref(out_inode)
        )
        _check_status(self._lib, code, "morze_fs_mkdir")
        return int(out_inode.value)

    def create(self, path: PathLikeStr) -> int:
        self._require_open()
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return int(self._native_client.create(path_str))
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
        handle = self._require_handle()
        out_inode = ctypes.c_uint64(0)
        code = self._lib.morze_fs_create(
            handle, _encode_path(path, "path"), ctypes.byref(out_inode)
        )
        _check_status(self._lib, code, "morze_fs_create")
        return int(out_inode.value)

    def unlink(self, path: PathLikeStr) -> None:
        self._require_open()
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                self._native_client.unlink(path_str)
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
            return
        handle = self._require_handle()
        code = self._lib.morze_fs_unlink(handle, _encode_path(path, "path"))
        _check_status(self._lib, code, "morze_fs_unlink")

    def rmdir(self, path: PathLikeStr) -> None:
        self._require_open()
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                self._native_client.rmdir(path_str)
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
            return
        handle = self._require_handle()
        code = self._lib.morze_fs_rmdir(handle, _encode_path(path, "path"))
        _check_status(self._lib, code, "morze_fs_rmdir")

    def rename(self, src: PathLikeStr, dst: PathLikeStr) -> None:
        handle = self._require_handle()
        code = self._lib.morze_fs_rename(
            handle, _encode_path(src, "src"), _encode_path(dst, "dst")
        )
        _check_status(self._lib, code, "morze_fs_rename")

    def stat(self, path: PathLikeStr) -> Dict[str, int]:
        self._require_open()
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return dict(self._native_client.stat(path_str))
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
        handle = self._require_handle()
        st = MorzeStat()
        code = self._lib.morze_fs_stat(
            handle, _encode_path(path, "path"), ctypes.byref(st)
        )
        _check_status(self._lib, code, "morze_fs_stat")
        return {
            "inode": int(st.inode),
            "kind": int(st.kind),
            "uid": int(st.uid),
            "gid": int(st.gid),
            "mode": int(st.mode),
            "size": int(st.size),
            "ctime_ms": int(st.ctime_ms),
            "mtime_ms": int(st.mtime_ms),
        }

    def readdir(self, path: PathLikeStr) -> List[str]:
        """Return directory entry names as a consistent list[str] on all backends."""
        return self.listdir(path)

    def listdir(self, path: PathLikeStr) -> List[str]:
        """Return directory entry names as list[str] on both PyO3 and ctypes."""
        self._require_open()
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return [str(e) for e in self._native_client.listdir(path_str)]
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
        handle = self._require_handle()
        out = MorzeBytes()
        code = self._lib.morze_fs_readdir_json(
            handle, _encode_path(path, "path"), ctypes.byref(out)
        )
        _check_status(self._lib, code, "morze_fs_readdir_json")
        raw = take_bytes(self._lib, out)
        if not raw:
            return []
        entries = json.loads(raw.decode("utf-8"))
        return [_extract_entry_name(e) for e in entries]

    def write_append(self, path: PathLikeStr, data: BufferLike) -> int:
        self._require_open()
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return int(self._native_client.write_append(path_str, data))
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
        handle = self._require_handle()
        ptr, length, _keepalive = _as_u8_ptr(data)
        out_size = ctypes.c_uint64(0)
        code = self._lib.morze_fs_write_append(
            handle, _encode_path(path, "path"), ptr, length, ctypes.byref(out_size)
        )
        _check_status(self._lib, code, "morze_fs_write_append")
        return int(out_size.value)

    def read_file(self, path: PathLikeStr) -> bytes:
        self._require_open()
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return bytes(self._native_client.read_file(path_str))
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
        handle = self._require_handle()
        out = MorzeBytes()
        code = self._lib.morze_fs_read_file(
            handle, _encode_path(path, "path"), ctypes.byref(out)
        )
        _check_status(self._lib, code, "morze_fs_read_file")
        return take_bytes(self._lib, out)

    def read_range(self, path: PathLikeStr, offset: int, length: int) -> bytes:
        self._require_open()
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if length < 0:
            raise ValueError("length must be non-negative")
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return bytes(
                    self._native_client.read_range(path_str, int(offset), int(length))
                )
            except _native_exc_type() as exc:
                raise _native_error_to_morze(exc) from exc
        handle = self._require_handle()
        buf = (ctypes.c_uint8 * length)() if length else (ctypes.c_uint8 * 1)()
        out_read = ctypes.c_size_t(0)
        code = self._lib.morze_fs_read_range(
            handle,
            _encode_path(path, "path"),
            int(offset),
            buf,
            length,
            ctypes.byref(out_read),
        )
        _check_status(self._lib, code, "morze_fs_read_range")
        return ctypes.string_at(buf, out_read.value)

    def seal_file(self, path: PathLikeStr) -> None:
        handle = self._require_handle()
        code = self._lib.morze_fs_seal_file(handle, _encode_path(path, "path"))
        _check_status(self._lib, code, "morze_fs_seal_file")

    def open(
        self,
        path: PathLikeStr,
        mode: str = "rb",
        *,
        rep_n: int = 1,
        rep_w: int = 1,
        commit_mode: int = MORZE_COMMIT_DEFAULT,
        max_chunk_bytes: int = 0,
    ) -> Union["MorzeReadFile", "MorzeWriteFile"]:
        """Open a Pythonic context-managed file handle for reading or appending.

        Supported modes:
          - "rb": random-access read handle backed by morze_read_open/read_at.
          - "ab": fast append handle backed by morze_append_open/write.
          - "wb": truncates/recreates the file and opens an append handle.
        """
        if mode == "rb":
            return MorzeReadFile(self, path)
        if mode in ("ab", "wb"):
            opts = MorzeAppendOpts(
                rep_n=int(rep_n),
                rep_w=int(rep_w),
                commit_mode=int(commit_mode),
                max_chunk_bytes=int(max_chunk_bytes),
            )
            return MorzeWriteFile(self, path, truncate=(mode == "wb"), opts=opts)
        raise ValueError(f"unsupported mode: {mode!r} (expected 'rb', 'ab', or 'wb')")

    def fsck(self) -> Dict[str, int]:
        handle = self._require_handle()
        report = MorzeFsckReport()
        code = self._lib.morze_fs_fsck(handle, ctypes.byref(report))
        _check_status(self._lib, code, "morze_fs_fsck")
        return {
            "shards_checked": int(report.shards_checked),
            "inodes_checked": int(report.inodes_checked),
            "issue_count": int(report.issue_count),
        }


class MorzeReadFile:
    """Context-managed read-only handle backed by NativeFsClient or ctypes FFI."""

    def __init__(self, fs: FsClient, path: PathLikeStr) -> None:
        self._fs = fs
        self._lib = fs._lib
        self._pos = 0
        self._path = _fspath_str(path, "path")
        self._native = fs._native_client is not None
        self._closed = False
        if self._native:
            fs._require_open()
            st = fs.stat(self._path)
            self._handle: Optional[int] = None
            self._size = int(st["size"])
            return
        c_path = self._path.encode("utf-8")
        fs_handle = fs._require_handle()
        handle = self._lib.morze_read_open(fs_handle, c_path)
        if not handle:
            msg = last_error(self._lib) or f"morze_read_open({path!r}) failed"
            raise MorzeError(msg)
        self._handle = handle
        self._size = int(self._lib.morze_read_size(handle))

    @property
    def size(self) -> int:
        return self._size

    def _require_open(self) -> None:
        if self._closed or (not self._native and not self._handle):
            raise MorzeError("MorzeReadFile is closed")

    def _require_handle(self) -> int:
        if self._closed or not self._handle:
            raise MorzeError("MorzeReadFile is closed")
        return self._handle

    def tell(self) -> int:
        self._require_open()
        return self._pos

    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        self._require_open()
        if whence == os.SEEK_SET:
            new_pos = int(offset)
        elif whence == os.SEEK_CUR:
            new_pos = self._pos + int(offset)
        elif whence == os.SEEK_END:
            new_pos = self._size + int(offset)
        else:
            raise ValueError(f"invalid whence: {whence}")
        if new_pos < 0:
            raise ValueError(f"negative seek position {new_pos}")
        self._pos = new_pos
        return self._pos

    def read(self, size: int = -1) -> bytes:
        self._require_open()
        if self._pos >= self._size:
            return b""
        remaining = self._size - self._pos
        to_read = remaining if size is None or size < 0 else min(int(size), remaining)
        if to_read <= 0:
            return b""
        if self._native:
            data = self._fs.read_range(self._path, self._pos, to_read)
            self._pos += len(data)
            return data
        handle = self._require_handle()
        fs_handle = self._fs._require_handle()
        buf = (ctypes.c_uint8 * to_read)()
        out_read = ctypes.c_size_t(0)
        code = self._lib.morze_read_at(
            handle,
            fs_handle,
            self._pos,
            buf,
            to_read,
            ctypes.byref(out_read),
        )
        _check_status(self._lib, code, "morze_read_at")
        n = int(out_read.value)
        self._pos += n
        return ctypes.string_at(buf, n)

    def readinto(self, buf: BufferLike) -> int:
        self._require_open()
        if self._native:
            mv = memoryview(buf)
            if mv.readonly:
                raise TypeError("buffer must be writable")
            if not mv.c_contiguous:
                raise BufferError("buffer must be C-contiguous")
            cap = mv.nbytes
            if cap == 0 or self._pos >= self._size:
                return 0
            data = self._fs.read_range(self._path, self._pos, cap)
            n = len(data)
            if n > 0:
                mv.cast("B")[:n] = data
                self._pos += n
            return n
        handle = self._require_handle()
        fs_handle = self._fs._require_handle()
        ptr, cap, _keepalive = _as_writable_u8_ptr(buf)
        if cap == 0 or self._pos >= self._size:
            return 0
        out_read = ctypes.c_size_t(0)
        code = self._lib.morze_read_at(
            handle,
            fs_handle,
            self._pos,
            ptr,
            cap,
            ctypes.byref(out_read),
        )
        _check_status(self._lib, code, "morze_read_at")
        n = int(out_read.value)
        self._pos += n
        return n

    def close(self) -> None:
        self._closed = True
        handle = self._handle
        if handle:
            self._handle = None
            self._lib.morze_read_close(handle)

    def __enter__(self) -> "MorzeReadFile":
        self._require_open()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


class MorzeWriteFile:
    """Context-managed append/write handle backed by NativeFsClient or ctypes FFI."""

    def __init__(
        self,
        fs: FsClient,
        path: PathLikeStr,
        *,
        truncate: bool = False,
        opts: Optional[MorzeAppendOpts] = None,
    ) -> None:
        self._fs = fs
        self._lib = fs._lib
        self._path = _fspath_str(path, "path")
        self._native = fs._native_client is not None
        self._closed = False
        self._last_size = 0
        if self._native:
            fs._require_open()
            if truncate:
                try:
                    fs.unlink(self._path)
                except MorzeError as exc:
                    if exc.code != MORZE_ERR_NOT_FOUND:
                        raise
                fs.create(self._path)
            self._handle: Optional[int] = None
            return
        c_path = self._path.encode("utf-8")
        fs_handle = fs._require_handle()
        if truncate:
            try:
                fs.unlink(path)
            except MorzeError as exc:
                if exc.code != MORZE_ERR_NOT_FOUND:
                    raise
            fs.create(path)
        append_opts = opts if opts is not None else MorzeAppendOpts(1, 1, MORZE_COMMIT_DEFAULT, 0)
        handle = self._lib.morze_append_open(fs_handle, c_path, append_opts)
        if not handle:
            msg = last_error(self._lib) or f"morze_append_open({path!r}) failed"
            raise MorzeError(msg)
        self._handle = handle

    def _require_open(self) -> None:
        if self._closed or (not self._native and not self._handle):
            raise MorzeError("MorzeWriteFile is closed")

    def _require_handle(self) -> int:
        if self._closed or not self._handle:
            raise MorzeError("MorzeWriteFile is closed")
        return self._handle

    def write(self, data: BufferLike) -> int:
        self._require_open()
        if self._native:
            mv = memoryview(data)
            length = mv.nbytes
            if length == 0:
                return 0
            self._last_size = self._fs.write_append(self._path, data)
            return length
        handle = self._require_handle()
        fs_handle = self._fs._require_handle()
        ptr, length, _keepalive = _as_u8_ptr(data)
        if length == 0:
            return 0
        out_offset = ctypes.c_uint64(0)
        code = self._lib.morze_append_write(
            handle,
            fs_handle,
            ptr,
            length,
            ctypes.byref(out_offset),
        )
        _check_status(self._lib, code, "morze_append_write")
        return length

    def flush(self) -> int:
        self._require_open()
        if self._native:
            return int(self._last_size)
        handle = self._require_handle()
        fs_handle = self._fs._require_handle()
        out_offset = ctypes.c_uint64(0)
        code = self._lib.morze_append_flush_meta(
            handle, fs_handle, ctypes.byref(out_offset)
        )
        _check_status(self._lib, code, "morze_append_flush_meta")
        return int(out_offset.value)

    def close(self) -> None:
        self._closed = True
        handle = self._handle
        if handle:
            self._handle = None
            out_offset = ctypes.c_uint64(0)
            fs_handle = self._fs._handle
            if fs_handle:
                code = self._lib.morze_append_close(
                    handle, fs_handle, ctypes.byref(out_offset)
                )
                _check_status(self._lib, code, "morze_append_close")
            else:
                self._lib.morze_append_free(handle)

    def __enter__(self) -> "MorzeWriteFile":
        self._require_open()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


class SnodeClient:
    """Non-thread-safe handle to a raw Morze snode client."""

    def __init__(self, handle: int, lib: Optional[ctypes.CDLL] = None) -> None:
        if not handle:
            raise ValueError("SnodeClient handle must be non-null")
        self._lib = lib if lib is not None else load_library()
        self._handle: Optional[int] = handle

    @classmethod
    def open_anchor(cls, anchor_path: PathLikeStr) -> "SnodeClient":
        lib = load_library()
        c_path = _encode_path(anchor_path, "anchor_path")
        handle = lib.morze_snode_open_anchor(c_path)
        if not handle:
            msg = last_error(lib) or f"morze_snode_open_anchor({anchor_path!r}) failed"
            raise MorzeError(msg)
        return cls(handle, lib=lib)

    def _require_handle(self) -> int:
        if not self._handle:
            raise MorzeError("SnodeClient is closed")
        return self._handle

    def close(self) -> None:
        handle = self._handle
        if handle:
            self._handle = None
            self._lib.morze_snode_close(handle)

    def __enter__(self) -> "SnodeClient":
        self._require_handle()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def enable_rdma(
        self,
        dev_name: str,
        gid_index: int = -1,
        threshold_bytes: int = 16384,
    ) -> None:
        """Enable RDMA transport for chunk transfers above threshold_bytes."""
        handle = self._require_handle()
        fn = getattr(self._lib, "morze_snode_enable_rdma", None)
        if fn is None:
            raise MorzeError("loaded libmorze_ffi.so does not export morze_snode_enable_rdma")
        c_dev = _encode_cstr(dev_name, "dev_name")
        code = fn(handle, c_dev, int(gid_index), int(threshold_bytes))
        _check_status(self._lib, code, "morze_snode_enable_rdma")

    def put(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        data: BufferLike,
        rep_n: int = 1,
        rep_w: int = 1,
    ) -> None:
        handle = self._require_handle()
        ptr, length, _keepalive = _as_u8_ptr(data)
        code = self._lib.morze_snode_put(
            handle,
            int(pool_id),
            int(chunk_lo),
            int(chunk_hi),
            ptr,
            length,
            int(rep_n),
            int(rep_w),
        )
        _check_status(self._lib, code, "morze_snode_put")

    def get(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        rep_n: int = 1,
        rep_w: int = 1,
    ) -> bytes:
        handle = self._require_handle()
        out = MorzeBytes()
        code = self._lib.morze_snode_get(
            handle,
            int(pool_id),
            int(chunk_lo),
            int(chunk_hi),
            int(rep_n),
            int(rep_w),
            ctypes.byref(out),
        )
        _check_status(self._lib, code, "morze_snode_get")
        return take_bytes(self._lib, out)

    def append(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        offset: int,
        data: BufferLike,
        rep_n: int = 1,
        rep_w: int = 1,
    ) -> int:
        handle = self._require_handle()
        ptr, length, _keepalive = _as_u8_ptr(data)
        out_new_len = ctypes.c_uint64(0)
        code = self._lib.morze_snode_append(
            handle,
            int(pool_id),
            int(chunk_lo),
            int(chunk_hi),
            int(offset),
            ptr,
            length,
            int(rep_n),
            int(rep_w),
            ctypes.byref(out_new_len),
        )
        _check_status(self._lib, code, "morze_snode_append")
        return int(out_new_len.value)

    def seal(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        rep_n: int = 1,
        rep_w: int = 1,
    ) -> int:
        handle = self._require_handle()
        out_len = ctypes.c_uint64(0)
        code = self._lib.morze_snode_seal(
            handle,
            int(pool_id),
            int(chunk_lo),
            int(chunk_hi),
            int(rep_n),
            int(rep_w),
            ctypes.byref(out_len),
        )
        _check_status(self._lib, code, "morze_snode_seal")
        return int(out_len.value)

    def delete(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        rep_n: int = 1,
        rep_w: int = 1,
    ) -> None:
        handle = self._require_handle()
        code = self._lib.morze_snode_delete(
            handle,
            int(pool_id),
            int(chunk_lo),
            int(chunk_hi),
            int(rep_n),
            int(rep_w),
        )
        _check_status(self._lib, code, "morze_snode_delete")
