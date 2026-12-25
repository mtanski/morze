"""High-level Python wrappers for Morze FsClient backed by PyO3 (morze._native)."""

import os
from typing import Any, Self

type PathLikeStr = str | os.PathLike[str]
type BufferLike = bytes | bytearray | memoryview

# Status codes matching morze.h (MORZE_OK / MORZE_ERR_*).
MORZE_OK = 0
MORZE_ERR_INVALID_ARG = 1
MORZE_ERR_NOT_FOUND = 2
MORZE_ERR_ALREADY_EXISTS = 3
MORZE_ERR_SEALED = 4
MORZE_ERR_OFFSET_MISMATCH = 5
MORZE_ERR_TIMEOUT = 6
MORZE_ERR_IO = 7
MORZE_ERR_INTERNAL = 8

# Append commit modes matching morze.h (MORZE_COMMIT_*).
MORZE_COMMIT_DEFAULT = 0
MORZE_COMMIT_PER_FLUSH = 1
MORZE_COMMIT_ON_SEAL_OR_ROLLOVER = 2

try:
    from . import _native as _native_mod  # type: ignore[attr-defined]
except ImportError:
    _native_mod = None


def using_pyo3() -> bool:
    """Return True if the native PyO3 extension (morze._native) is loaded."""
    return _native_mod is not None


class MorzeError(RuntimeError):
    """Exception raised when a Morze operation fails."""

    def __init__(self, message: str, code: int = MORZE_ERR_INTERNAL) -> None:
        super().__init__(message)
        self.code = code


def _require_native() -> Any:
    if _native_mod is None:
        raise MorzeError(
            "morze._native PyO3 extension is not installed; "
            "build it with `maturin develop` in client/lang/python"
        )
    return _native_mod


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


def _native_error_to_morze(exc: BaseException) -> MorzeError:
    """Translate a morze._native exception into MorzeError with status code."""
    code = MORZE_ERR_INTERNAL
    if _native_mod is not None:
        if isinstance(exc, getattr(_native_mod, "MorzeInvalidArgError", ())):
            code = MORZE_ERR_INVALID_ARG
        elif isinstance(exc, getattr(_native_mod, "MorzeNotFoundError", ())):
            code = MORZE_ERR_NOT_FOUND
        elif isinstance(exc, getattr(_native_mod, "MorzeAlreadyExistsError", ())):
            code = MORZE_ERR_ALREADY_EXISTS
        elif isinstance(exc, getattr(_native_mod, "MorzeSealedError", ())):
            code = MORZE_ERR_SEALED
        elif isinstance(exc, getattr(_native_mod, "MorzeOffsetMismatchError", ())):
            code = MORZE_ERR_OFFSET_MISMATCH
        elif isinstance(exc, getattr(_native_mod, "MorzeTimeoutError", ())):
            code = MORZE_ERR_TIMEOUT
        elif isinstance(exc, getattr(_native_mod, "MorzeIoError", ())):
            code = MORZE_ERR_IO
        elif isinstance(exc, getattr(_native_mod, "MorzeInternalError", ())):
            code = MORZE_ERR_INTERNAL
    return MorzeError(str(exc), code=code)


def _native_exc_type() -> tuple[type[BaseException], ...]:
    if _native_mod is None:
        return ()
    return (_native_mod.MorzeError,)


def rdma_available() -> bool:
    """Return True if the loaded morze._native extension reports RDMA support."""
    if _native_mod is None:
        return False
    return bool(_native_mod.rdma_available())


def gpu_rdma_available() -> bool:
    """Return True if the loaded morze._native extension reports GPUDirect RDMA support."""
    if _native_mod is None:
        return False
    return bool(_native_mod.gpu_rdma_available())


class FsClient:
    """Non-thread-safe handle to a Morze filesystem client (PyO3 backend).

    Always close explicitly via ``with FsClient.open_anchor(...)`` or
    ``close()`` on the creating thread rather than relying on garbage
    collection.
    """

    def __init__(self, _native_client: Any) -> None:
        if _native_client is None:
            raise ValueError("FsClient native handle must be non-null")
        self._native_client: Any | None = _native_client
        self._closed = False

    @classmethod
    def open_anchor(cls, anchor_path: PathLikeStr) -> Self:
        native = _require_native()
        path_str = _fspath_str(anchor_path, "anchor_path")
        try:
            nc = native.NativeFsClient.open_anchor(path_str)
        except native.MorzeError as exc:
            raise _native_error_to_morze(exc) from exc
        return cls(_native_client=nc)

    def _require_open(self) -> Any:
        if self._closed or self._native_client is None:
            raise MorzeError("FsClient is closed")
        return self._native_client

    def close(self) -> None:
        self._closed = True
        nc = self._native_client
        if nc is not None:
            self._native_client = None
            nc.close()

    def __enter__(self) -> Self:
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
        threshold_bytes: int = 65536,
    ) -> None:
        """Enable RDMA transport for data transfers above threshold_bytes."""
        nc = self._require_open()
        if not isinstance(dev_name, str):
            raise TypeError(f"dev_name must be str, got {type(dev_name).__name__}")
        if "\x00" in dev_name:
            raise ValueError("dev_name must not contain NUL bytes")
        tb = int(threshold_bytes)
        if tb < 0:
            raise ValueError("threshold_bytes must be non-negative")
        try:
            nc.enable_rdma(
                dev_name,
                gid_index=int(gid_index),
                threshold_bytes=tb if tb > 0 else None,
            )
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def mkdir(self, path: PathLikeStr) -> int:
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return int(nc.mkdir(path_str))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def create(self, path: PathLikeStr) -> int:
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return int(nc.create(path_str))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def rename(self, src: PathLikeStr, dst: PathLikeStr) -> None:
        nc = self._require_open()
        src_str = _fspath_str(src, "src")
        dst_str = _fspath_str(dst, "dst")
        try:
            nc.rename(src_str, dst_str)
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def unlink(self, path: PathLikeStr) -> None:
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            nc.unlink(path_str)
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def rmdir(self, path: PathLikeStr) -> None:
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            nc.rmdir(path_str)
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def lock_file(self, path: PathLikeStr, owner_id: int, ttl_ms: int) -> int:
        """Acquire an advisory lease lock on path and return its lease_epoch."""
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return int(nc.lock_file(path_str, int(owner_id), int(ttl_ms)))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def unlock_file(
        self, path: PathLikeStr, owner_id: int, lease_epoch: int
    ) -> None:
        """Release a fenced advisory lease lock held by (owner_id, lease_epoch)."""
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            nc.unlock_file(path_str, int(owner_id), int(lease_epoch))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def seal_file(self, path: PathLikeStr) -> None:
        """Seal the open tail chunk of path."""
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            nc.seal_file(path_str)
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def stat(self, path: PathLikeStr) -> dict[str, int]:
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return dict(nc.stat(path_str))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def readdir(self, path: PathLikeStr) -> list[str]:
        """Return directory entry names as list[str]."""
        return self.listdir(path)

    def listdir(self, path: PathLikeStr) -> list[str]:
        """Return directory entry names as list[str]."""
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return [str(e) for e in nc.listdir(path_str)]
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def write_append(self, path: PathLikeStr, data: BufferLike) -> int:
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return int(nc.write_append(path_str, data))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def read_file(self, path: PathLikeStr) -> bytes:
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return bytes(nc.read_file(path_str))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def read_range(self, path: PathLikeStr, offset: int, length: int) -> bytes:
        nc = self._require_open()
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if length < 0:
            raise ValueError("length must be non-negative")
        path_str = _fspath_str(path, "path")
        try:
            return bytes(nc.read_range(path_str, int(offset), int(length)))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def open(
        self,
        path: PathLikeStr,
        mode: str = "rb",
    ) -> "MorzeReadFile | MorzeWriteFile":
        """Open a Pythonic context-managed file handle for reading or appending."""
        if mode == "rb":
            return MorzeReadFile(self, path)
        if mode in ("ab", "wb"):
            return MorzeWriteFile(self, path, truncate=(mode == "wb"))
        raise ValueError(f"unsupported mode: {mode!r} (expected 'rb', 'ab', or 'wb')")


class MorzeReadFile:
    """Context-managed read-only handle backed by NativeFsClient."""

    def __init__(self, fs: FsClient, path: PathLikeStr) -> None:
        self._fs = fs
        self._pos = 0
        self._path = _fspath_str(path, "path")
        self._closed = False
        fs._require_open()
        st = fs.stat(self._path)
        self._size = int(st["size"])

    @property
    def size(self) -> int:
        return self._size

    def _require_open(self) -> None:
        if self._closed:
            raise MorzeError("MorzeReadFile is closed")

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
        data = self._fs.read_range(self._path, self._pos, to_read)
        self._pos += len(data)
        return data

    def readinto(self, buf: BufferLike) -> int:
        self._require_open()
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

    def close(self) -> None:
        self._closed = True

    def __enter__(self) -> Self:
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
    """Context-managed append/write handle backed by NativeFsClient."""

    def __init__(
        self,
        fs: FsClient,
        path: PathLikeStr,
        *,
        truncate: bool = False,
    ) -> None:
        self._fs = fs
        self._path = _fspath_str(path, "path")
        self._closed = False
        self._last_size = 0
        fs._require_open()
        if truncate:
            try:
                fs.unlink(self._path)
            except MorzeError as exc:
                if exc.code != MORZE_ERR_NOT_FOUND:
                    raise
            fs.create(self._path)

    def _require_open(self) -> None:
        if self._closed:
            raise MorzeError("MorzeWriteFile is closed")

    def write(self, data: BufferLike) -> int:
        self._require_open()
        mv = memoryview(data)
        length = mv.nbytes
        if length == 0:
            return 0
        self._last_size = self._fs.write_append(self._path, data)
        return length

    def flush(self) -> int:
        self._require_open()
        return int(self._last_size)

    def close(self) -> None:
        self._closed = True

    def __enter__(self) -> Self:
        self._require_open()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass
