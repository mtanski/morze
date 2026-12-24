"""Optional GPUDirect RDMA wrappers for raw device pointers and CUDA tensors."""

from __future__ import annotations

import ctypes
from enum import IntEnum
from pathlib import Path
from typing import Any, Optional, Tuple

from ._ffi import last_error, load_library
from .client import (
    MorzeError,
    PathLikeStr,
    _check_status,
    _encode_cstr,
    _encode_path,
    _fspath_str,
    _native_mod,
)


class GpuRdmaMode(IntEnum):
    """Registration fallback policy for GPUDirect RDMA transfers.

    ``STRICT`` requires direct GPU MR registration (``dmabuf`` or
    ``nvidia-peermem``) and fails otherwise. ``ALLOW_HOST_STAGING`` permits
    a host-staged fallback without GPU MR registration.
    """

    STRICT = 0
    ALLOW_HOST_STAGING = 1


def _validate_tensor(tensor: Any) -> Tuple[int, int]:
    """Validate a duck-typed CUDA tensor and return (data_ptr, nbytes).

    Accepts any object exposing `.data_ptr()`, `.numel()`, `.element_size()`,
    and `.is_cuda` (for example PyTorch or CuPy tensors) without importing
    either library.
    """
    required = ("data_ptr", "numel", "element_size", "is_cuda")
    missing = [name for name in required if not hasattr(tensor, name)]
    if missing:
        raise TypeError(
            "tensor is missing required attribute(s): " + ", ".join(missing)
        )

    is_cuda = tensor.is_cuda
    if not bool(is_cuda):
        raise ValueError("tensor must reside on a CUDA device (is_cuda is False)")

    if hasattr(tensor, "is_contiguous") and callable(tensor.is_contiguous):
        if not bool(tensor.is_contiguous()):
            raise ValueError("tensor must be contiguous in device memory")

    ptr = int(tensor.data_ptr())
    nbytes = int(tensor.numel()) * int(tensor.element_size())
    if nbytes < 0:
        raise ValueError("tensor byte length must be non-negative")
    if nbytes > 0 and ptr == 0:
        raise ValueError("tensor has null data_ptr() for non-empty buffer")
    return ptr, nbytes


def _validate_ptr(dev_ptr: int, length: int) -> Tuple[int, int]:
    ptr = int(dev_ptr)
    nbytes = int(length)
    if nbytes < 0:
        raise ValueError("length must be non-negative")
    if nbytes > 0 and ptr == 0:
        raise ValueError("dev_ptr must be non-null when length > 0")
    return ptr, nbytes


def _resolve_stream(stream: Optional[Any]) -> Optional[int]:
    if stream is None:
        return None
    if hasattr(stream, "cuda_stream"):
        return int(stream.cuda_stream)
    return int(stream)


class GpuFsClient:
    """Context-managed GPU RDMA client backed by PyO3 or ctypes FFI.

    In ``GpuRdmaMode.STRICT``, transfers require GPU MR registration
    (``dmabuf`` or ``nvidia-peermem``). ``GpuRdmaMode.ALLOW_HOST_STAGING``
    permits host-staged fallback without GPU MR registration.
    """

    def __init__(
        self,
        handle: int,
        lib: Optional[ctypes.CDLL] = None,
        mode: GpuRdmaMode = GpuRdmaMode.STRICT,
        _native_client: Optional[Any] = None,
    ) -> None:
        self._native_client = _native_client
        if _native_client is None and not handle:
            raise ValueError("GpuFsClient handle must be non-null")
        self._lib = lib if lib is not None else (None if _native_client is not None else load_library())
        self._mode = GpuRdmaMode(mode)
        self._handle: Optional[int] = handle if _native_client is None else None

    @classmethod
    def open_anchor(
        cls,
        anchor_path: PathLikeStr,
        rdma_dev: Optional[str] = None,
        mode: GpuRdmaMode = GpuRdmaMode.STRICT,
    ) -> "GpuFsClient":
        """Read an anchor JSON file from disk and open a GpuFsClient."""
        path_str = _fspath_str(anchor_path, "anchor_path")
        gpu_mode = GpuRdmaMode(mode)
        if _native_mod is not None:
            try:
                nc = _native_mod.NativeGpuFsClient.open_anchor(
                    path_str, rdma_dev=rdma_dev, mode=int(gpu_mode)
                )
            except _native_mod.MorzeError as exc:
                raise MorzeError(str(exc)) from exc
            return cls(0, mode=gpu_mode, _native_client=nc)
        try:
            anchor_json = Path(path_str).read_text(encoding="utf-8")
        except OSError as exc:
            raise MorzeError(f"failed to read anchor file {path_str!r}: {exc}") from exc
        return cls.open_anchor_json(anchor_json, rdma_dev=rdma_dev, mode=gpu_mode)

    @classmethod
    def open_anchor_json(
        cls,
        anchor_json: str,
        rdma_dev: Optional[str] = None,
        mode: GpuRdmaMode = GpuRdmaMode.STRICT,
    ) -> "GpuFsClient":
        """Open a GpuFsClient directly from an anchor JSON string."""
        lib = load_library()
        open_fn = getattr(lib, "morze_gpu_fs_open", None)
        if open_fn is None:
            raise MorzeError("loaded libmorze_ffi.so does not export morze_gpu_fs_open")
        c_anchor = _encode_cstr(anchor_json, "anchor_json")
        c_dev = _encode_cstr(rdma_dev, "rdma_dev") if rdma_dev is not None else None
        gpu_mode = GpuRdmaMode(mode)
        handle = open_fn(c_anchor, c_dev, int(gpu_mode))
        if not handle:
            msg = last_error(lib) or "morze_gpu_fs_open failed"
            raise MorzeError(msg)
        return cls(handle, lib=lib, mode=gpu_mode)

    @property
    def mode(self) -> GpuRdmaMode:
        return self._mode

    def _require_handle(self) -> int:
        if not self._handle:
            raise MorzeError("GpuFsClient is closed")
        return self._handle

    def close(self) -> None:
        if self._native_client is not None:
            nc = self._native_client
            self._native_client = None
            nc.close()
            return
        handle = self._handle
        if handle:
            self._handle = None
            free_fn = getattr(self._lib, "morze_gpu_fs_free", None)
            if free_fn is not None:
                free_fn(handle)

    def __enter__(self) -> "GpuFsClient":
        if self._native_client is None:
            self._require_handle()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def read_into_ptr(
        self,
        path: PathLikeStr,
        dev_ptr: int,
        length: int,
        offset: int = 0,
        stream: Optional[Any] = None,
    ) -> int:
        """Read up to length bytes from path at offset into CUDA dev_ptr."""
        if offset < 0:
            raise ValueError("offset must be non-negative")
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return int(
                    self._native_client.read_into_ptr(
                        path_str, int(offset), nbytes, ptr, _resolve_stream(stream)
                    )
                )
            except _native_mod.MorzeError as exc:
                raise MorzeError(str(exc)) from exc
        handle = self._require_handle()
        fn = getattr(self._lib, "morze_gpu_fs_read_into_ptr", None)
        if fn is None:
            raise MorzeError(
                "loaded libmorze_ffi.so does not export morze_gpu_fs_read_into_ptr"
            )
        out_read = ctypes.c_size_t(0)
        code = fn(
            handle,
            _encode_path(path, "path"),
            int(offset),
            nbytes,
            ptr,
            _resolve_stream(stream),
            ctypes.byref(out_read),
        )
        _check_status(self._lib, code, "morze_gpu_fs_read_into_ptr")
        return int(out_read.value)

    def write_from_ptr(
        self,
        path: PathLikeStr,
        dev_ptr: int,
        length: int,
        stream: Optional[Any] = None,
    ) -> int:
        """Write length bytes from CUDA dev_ptr to path and return length."""
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return int(
                    self._native_client.write_from_ptr(
                        path_str, ptr, nbytes, _resolve_stream(stream)
                    )
                )
            except _native_mod.MorzeError as exc:
                raise MorzeError(str(exc)) from exc
        handle = self._require_handle()
        fn = getattr(self._lib, "morze_gpu_fs_write_from_ptr", None)
        if fn is None:
            raise MorzeError(
                "loaded libmorze_ffi.so does not export morze_gpu_fs_write_from_ptr"
            )
        code = fn(
            handle,
            _encode_path(path, "path"),
            ptr,
            nbytes,
            _resolve_stream(stream),
        )
        _check_status(self._lib, code, "morze_gpu_fs_write_from_ptr")
        return nbytes

    def append_from_ptr(
        self,
        path: PathLikeStr,
        dev_ptr: int,
        length: int,
        stream: Optional[Any] = None,
    ) -> int:
        """Append length bytes from CUDA dev_ptr to path and return new size."""
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        if self._native_client is not None:
            path_str = _fspath_str(path, "path")
            try:
                return int(
                    self._native_client.append_from_ptr(
                        path_str, ptr, nbytes, _resolve_stream(stream)
                    )
                )
            except _native_mod.MorzeError as exc:
                raise MorzeError(str(exc)) from exc
        handle = self._require_handle()
        fn = getattr(self._lib, "morze_gpu_fs_append_from_ptr", None)
        if fn is None:
            raise MorzeError(
                "loaded libmorze_ffi.so does not export morze_gpu_fs_append_from_ptr"
            )
        out_new_size = ctypes.c_uint64(0)
        code = fn(
            handle,
            _encode_path(path, "path"),
            ptr,
            nbytes,
            _resolve_stream(stream),
            ctypes.byref(out_new_size),
        )
        _check_status(self._lib, code, "morze_gpu_fs_append_from_ptr")
        return int(out_new_size.value)

    def read_into_tensor(
        self,
        path: PathLikeStr,
        tensor: Any,
        offset: int = 0,
        stream: Optional[Any] = None,
    ) -> int:
        """Read from path at offset into a contiguous duck-typed CUDA tensor."""
        ptr, nbytes = _validate_tensor(tensor)
        return self.read_into_ptr(path, ptr, nbytes, offset=offset, stream=stream)

    def write_from_tensor(
        self,
        path: PathLikeStr,
        tensor: Any,
        stream: Optional[Any] = None,
    ) -> int:
        """Write a contiguous duck-typed CUDA tensor to path."""
        ptr, nbytes = _validate_tensor(tensor)
        return self.write_from_ptr(path, ptr, nbytes, stream=stream)

    def append_from_tensor(
        self,
        path: PathLikeStr,
        tensor: Any,
        stream: Optional[Any] = None,
    ) -> int:
        """Append a contiguous duck-typed CUDA tensor to path and return new size."""
        ptr, nbytes = _validate_tensor(tensor)
        return self.append_from_ptr(path, ptr, nbytes, stream=stream)
