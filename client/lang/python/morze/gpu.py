"""Optional GPUDirect RDMA wrappers for raw device pointers and CUDA tensors."""

from enum import IntEnum
from typing import Any, Self
import weakref

from .client import (
    MorzeError,
    PathLikeStr,
    _fspath_str,
    _native_error_to_morze,
    _native_exc_type,
    _require_native,
)


class GpuRdmaMode(IntEnum):
    """Registration fallback policy for GPUDirect RDMA transfers.

    ``STRICT`` requires direct GPU MR registration (``dmabuf`` or
    ``nvidia-peermem``) and fails otherwise. ``ALLOW_HOST_STAGING`` permits
    a host-staged fallback without GPU MR registration.
    """

    STRICT = 0
    ALLOW_HOST_STAGING = 1


def _validate_tensor(tensor: Any) -> tuple[int, int]:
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


def _validate_ptr(dev_ptr: int, length: int) -> tuple[int, int]:
    ptr = int(dev_ptr)
    nbytes = int(length)
    if nbytes < 0:
        raise ValueError("length must be non-negative")
    if nbytes > 0 and ptr == 0:
        raise ValueError("dev_ptr must be non-null when length > 0")
    return ptr, nbytes


def _resolve_stream(stream: Any | None) -> int | None:
    if stream is None:
        return None
    if hasattr(stream, "cuda_stream"):
        return int(stream.cuda_stream)
    return int(stream)


def _evict_cb(
    client_ref: weakref.ReferenceType["GpuFsClient"],
    dev_ptr: int,
    length: int,
) -> None:
    client = client_ref()
    if client is None:
        return
    try:
        client.evict_ptr(dev_ptr, length)
    except Exception:
        pass


class GpuFsClient:
    """Context-managed GPU RDMA client backed by morze._native (PyO3).

    In ``GpuRdmaMode.STRICT``, transfers require GPU MR registration
    (``dmabuf`` or ``nvidia-peermem``). ``GpuRdmaMode.ALLOW_HOST_STAGING``
    permits host-staged fallback without GPU MR registration.
    """

    def __init__(
        self,
        _native_client: Any,
        mode: GpuRdmaMode = GpuRdmaMode.STRICT,
    ) -> None:
        if _native_client is None:
            raise ValueError("GpuFsClient native handle must be non-null")
        self._native_client: Any | None = _native_client
        self._mode = GpuRdmaMode(mode)
        self._tensor_finalizers: weakref.WeakKeyDictionary[
            Any, dict[tuple[int, int], weakref.finalize]
        ] = weakref.WeakKeyDictionary()

    def _register_tensor_finalizer(
        self, tensor: Any, dev_ptr: int, nbytes: int
    ) -> None:
        if nbytes == 0 or dev_ptr == 0:
            return
        try:
            entries = self._tensor_finalizers.get(tensor)
            if entries is None:
                entries = {}
                self._tensor_finalizers[tensor] = entries
            key = (dev_ptr, nbytes)
            existing = entries.get(key)
            if existing is not None and existing.alive:
                return
            entries[key] = weakref.finalize(
                tensor, _evict_cb, weakref.ref(self), dev_ptr, nbytes
            )
        except TypeError:
            # Duck-typed tensor does not support weak references.
            pass

    @classmethod
    def open_anchor(
        cls,
        anchor_path: PathLikeStr,
        rdma_dev: str | None = None,
        mode: GpuRdmaMode = GpuRdmaMode.STRICT,
    ) -> Self:
        """Read an anchor JSON file from disk and open a GpuFsClient."""
        native = _require_native()
        path_str = _fspath_str(anchor_path, "anchor_path")
        gpu_mode = GpuRdmaMode(mode)
        try:
            nc = native.NativeGpuFsClient.open_anchor(
                path_str, rdma_dev=rdma_dev, mode=int(gpu_mode)
            )
        except native.MorzeError as exc:
            raise _native_error_to_morze(exc) from exc
        return cls(_native_client=nc, mode=gpu_mode)

    @property
    def mode(self) -> GpuRdmaMode:
        return self._mode

    def _require_open(self) -> Any:
        if self._native_client is None:
            raise MorzeError("GpuFsClient is closed")
        return self._native_client

    def close(self) -> None:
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

    def read_into_ptr(
        self,
        path: PathLikeStr,
        dev_ptr: int,
        length: int,
        offset: int = 0,
        stream: Any | None = None,
    ) -> int:
        """Read up to length bytes from path at offset into CUDA dev_ptr."""
        if offset < 0:
            raise ValueError("offset must be non-negative")
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return int(
                nc.read_into_ptr(
                    path_str, int(offset), nbytes, ptr, _resolve_stream(stream)
                )
            )
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def write_from_ptr(
        self,
        path: PathLikeStr,
        dev_ptr: int,
        length: int,
        stream: Any | None = None,
    ) -> int:
        """Write length bytes from CUDA dev_ptr to path and return length."""
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return int(
                nc.write_from_ptr(path_str, ptr, nbytes, _resolve_stream(stream))
            )
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def append_from_ptr(
        self,
        path: PathLikeStr,
        dev_ptr: int,
        length: int,
        stream: Any | None = None,
    ) -> int:
        """Append length bytes from CUDA dev_ptr to path and return new size."""
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return int(
                nc.append_from_ptr(path_str, ptr, nbytes, _resolve_stream(stream))
            )
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def evict_ptr(self, dev_ptr: int, length: int) -> bool:
        """Evict and deregister any cached GPU MR for [dev_ptr, dev_ptr + length)."""
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        if nbytes == 0 or ptr == 0:
            return False
        nc = self._native_client
        if nc is None:
            return False
        try:
            return bool(nc.evict_ptr(ptr, nbytes))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def evict_tensor(self, tensor: Any) -> bool:
        """Evict and deregister any cached GPU MR backing a duck-typed CUDA tensor."""
        ptr, nbytes = _validate_tensor(tensor)
        return self.evict_ptr(ptr, nbytes)

    def read_into_tensor(
        self,
        path: PathLikeStr,
        tensor: Any,
        offset: int = 0,
        stream: Any | None = None,
    ) -> int:
        """Read from path at offset into a contiguous duck-typed CUDA tensor."""
        ptr, nbytes = _validate_tensor(tensor)
        # Register before the native call so mid-transfer errors still evict cached MRs.
        self._register_tensor_finalizer(tensor, ptr, nbytes)
        return self.read_into_ptr(path, ptr, nbytes, offset=offset, stream=stream)

    def write_from_tensor(
        self,
        path: PathLikeStr,
        tensor: Any,
        stream: Any | None = None,
    ) -> int:
        """Write a contiguous duck-typed CUDA tensor to path."""
        ptr, nbytes = _validate_tensor(tensor)
        # Register before the native call so mid-transfer errors still evict cached MRs.
        self._register_tensor_finalizer(tensor, ptr, nbytes)
        return self.write_from_ptr(path, ptr, nbytes, stream=stream)

    def append_from_tensor(
        self,
        path: PathLikeStr,
        tensor: Any,
        stream: Any | None = None,
    ) -> int:
        """Append a contiguous duck-typed CUDA tensor to path and return new size."""
        ptr, nbytes = _validate_tensor(tensor)
        # Register before the native call so mid-transfer errors still evict cached MRs.
        self._register_tensor_finalizer(tensor, ptr, nbytes)
        return self.append_from_ptr(path, ptr, nbytes, stream=stream)
