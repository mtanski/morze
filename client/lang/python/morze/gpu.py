"""GPUDirect RDMA wrappers for raw device pointers and CUDA tensors."""

from enum import IntEnum
from typing import Any, Self
import warnings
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

    if not bool(tensor.is_cuda):
        raise ValueError("tensor must reside on a CUDA device (is_cuda is False)")

    if hasattr(tensor, "is_contiguous") and callable(tensor.is_contiguous):
        if not bool(tensor.is_contiguous()):
            raise ValueError("tensor must be contiguous in device memory")

    ptr = int(tensor.data_ptr())
    nbytes = int(tensor.numel()) * int(tensor.element_size())
    if ptr < 0:
        raise ValueError("tensor data_ptr() must be non-negative")
    if nbytes < 0:
        raise ValueError("tensor byte length must be non-negative")
    if nbytes > 0 and ptr == 0:
        raise ValueError("tensor has null data_ptr() for non-empty buffer")
    return ptr, nbytes


_DEFAULT_MAX_GPU_STAGE_BYTES = 64 * 1024 * 1024


def _max_gpu_stage_bytes() -> int:
    from . import client as _client

    mod = _client._native_mod
    if mod is not None and hasattr(mod, "MAX_GPU_STAGE_BYTES"):
        return int(mod.MAX_GPU_STAGE_BYTES)
    return _DEFAULT_MAX_GPU_STAGE_BYTES


def _validate_ptr(dev_ptr: int, length: int) -> tuple[int, int]:
    ptr = int(dev_ptr)
    nbytes = int(length)
    if ptr < 0:
        raise ValueError("dev_ptr must be non-negative")
    if nbytes < 0:
        raise ValueError("length must be non-negative")
    if nbytes > 0 and ptr == 0:
        raise ValueError("dev_ptr must be non-null when length > 0")
    if ptr + nbytes > (1 << 64) - 1:
        raise ValueError(
            f"dev_ptr ({ptr:#x}) + length ({nbytes}) overflows u64"
        )
    return ptr, nbytes


def _validate_evict_ptr(dev_ptr: int) -> int:
    ptr = int(dev_ptr)
    if ptr <= 0:
        raise ValueError("dev_ptr must be a positive integer")
    return ptr


def _resolve_stream(stream: Any | None) -> int | None:
    if stream is None:
        return None
    handle = int(stream.cuda_stream) if hasattr(stream, "cuda_stream") else int(stream)
    if handle < 0:
        raise ValueError("stream handle must be non-negative")
    return handle


def _finalizer_owner(tensor: Any) -> Any:
    """Prefer untyped_storage() so tensor views do not prematurely evict shared VRAM."""
    storage_fn = getattr(tensor, "untyped_storage", None)
    if callable(storage_fn):
        storage = storage_fn()
        if storage is not None:
            return storage
    return tensor


def _evict_cb(
    client_ref: weakref.ReferenceType["GpuSnodeClient | GpuFsClient"],
    owner_id: int,
    dev_ptr: int,
    gen: int,
) -> None:
    client = client_ref()
    if client is None:
        return
    entry = client._tensor_finalizers.get(owner_id)
    if entry is not None and entry[0] == dev_ptr and entry[1] == gen:
        client._tensor_finalizers.pop(owner_id, None)
    if client._ptr_gen.get(dev_ptr) != gen:
        # Superseded by explicit evict_ptr(), close(), or a newer registration (ABA guard).
        return
    try:
        client.evict_ptr(dev_ptr)
    except Exception as exc:
        client._gc_evict_errors += 1
        warnings.warn(
            f"GPU MR eviction during GC failed for {dev_ptr:#x}: {exc} "
            "(always close GPU clients explicitly on the creating thread)",
            RuntimeWarning,
            stacklevel=2,
        )


class _GpuClientBase:
    """Shared lifecycle, generation-guarded MR eviction, and tensor finalizer helpers.

    Instances are not thread-safe. Always call ``close()`` explicitly (or use
    ``with``) on the creating thread rather than relying on GC.
    """

    def __init__(self, _native_client: Any, mode: GpuRdmaMode, label: str) -> None:
        if _native_client is None:
            raise ValueError(f"{label} native handle must be non-null")
        self._native_client: Any | None = _native_client
        self._mode = GpuRdmaMode(mode)
        self._label = label
        # Keyed by id(owner) -> (dev_ptr, gen, finalizer) to avoid WeakKeyDictionary
        # calling PyTorch Tensor.__eq__ on hash collisions.
        self._tensor_finalizers: dict[int, tuple[int, int, weakref.finalize]] = {}
        self._ptr_gen: dict[int, int] = {}
        self._gc_evict_errors: int = 0

    @property
    def mode(self) -> GpuRdmaMode:
        return self._mode

    def _require_open(self) -> Any:
        if self._native_client is None:
            raise MorzeError(f"{self._label} is closed")
        return self._native_client

    def _register_tensor_finalizer(self, tensor: Any, dev_ptr: int, nbytes: int) -> None:
        if nbytes == 0 or dev_ptr == 0:
            return
        owner = _finalizer_owner(tensor)
        owner_id = id(owner)
        existing = self._tensor_finalizers.get(owner_id)
        if existing is not None:
            old_ptr, old_gen, old_fin = existing
            peeked = old_fin.peek()
            if (
                old_fin.alive
                and peeked is not None
                and peeked[0] is owner
                and old_ptr == dev_ptr
                and self._ptr_gen.get(dev_ptr) == old_gen
            ):
                return
            old_fin.detach()
            self._tensor_finalizers.pop(owner_id, None)

        gen = self._ptr_gen.get(dev_ptr, 0) + 1
        self._ptr_gen[dev_ptr] = gen
        try:
            fin = weakref.finalize(owner, _evict_cb, weakref.ref(self), owner_id, dev_ptr, gen)
        except TypeError:
            warnings.warn(
                f"cannot attach GC finalizer to {type(owner).__name__}; "
                f"call evict_ptr({dev_ptr:#x}) or evict_after=True before freeing CUDA memory",
                RuntimeWarning,
                stacklevel=3,
            )
            return
        self._tensor_finalizers[owner_id] = (dev_ptr, gen, fin)

    def _detach_ptr_finalizers(self, dev_ptr: int) -> None:
        stale_ids = [
            oid for oid, (ptr, _gen, _fin) in self._tensor_finalizers.items() if ptr == dev_ptr
        ]
        for oid in stale_ids:
            _, _, fin = self._tensor_finalizers.pop(oid)
            fin.detach()

    def close(self) -> None:
        nc = self._native_client
        if nc is not None:
            self._native_client = None
            self._ptr_gen.clear()
            for _, _, fin in self._tensor_finalizers.values():
                fin.detach()
            self._tensor_finalizers.clear()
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

    def evict_ptr(self, dev_ptr: int) -> int:
        """Evict and deregister all idle cached GPU MRs matching dev_ptr.

        Returns the number of evicted memory region entries (0 when closed).
        """
        ptr = _validate_evict_ptr(dev_ptr)
        # Advance generation and detach tracked finalizers so stale GC callbacks
        # cannot evict a future allocation that reuses the same device address.
        self._ptr_gen[ptr] = self._ptr_gen.get(ptr, 0) + 1
        self._detach_ptr_finalizers(ptr)
        nc = self._native_client
        if nc is None:
            return 0
        try:
            return int(nc.evict_ptr(ptr))
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def evict_tensor(self, tensor: Any) -> int:
        """Evict and deregister all idle cached GPU MRs backing a CUDA tensor."""
        ptr, nbytes = _validate_tensor(tensor)
        if nbytes == 0 or ptr == 0:
            return 0
        return self.evict_ptr(ptr)


class GpuSnodeClient(_GpuClientBase):
    """Context-managed GPUDirect RDMA chunk client backed by morze._native.

    Closing the client (or exiting its ``with`` block) deregisters all cached
    GPU memory regions. Callers passing raw device pointers must call
    ``evict_ptr(dev_ptr)`` before freeing that CUDA allocation.
    """

    def __init__(
        self,
        _native_client: Any,
        mode: GpuRdmaMode = GpuRdmaMode.STRICT,
    ) -> None:
        super().__init__(_native_client, mode, "GpuSnodeClient")

    @classmethod
    def open_anchor(
        cls,
        anchor_path: PathLikeStr,
        rdma_dev: str | None = None,
        mode: GpuRdmaMode = GpuRdmaMode.STRICT,
        allow_peermem: bool = False,
    ) -> Self:
        """Read an anchor JSON file from disk and open a GpuSnodeClient."""
        native = _require_native()
        path_str = _fspath_str(anchor_path, "anchor_path")
        gpu_mode = GpuRdmaMode(mode)
        try:
            kwargs: dict[str, Any] = {"rdma_dev": rdma_dev, "mode": int(gpu_mode)}
            if allow_peermem:
                kwargs["allow_peermem"] = True
            nc = native.NativeGpuSnodeClient.open_anchor(path_str, **kwargs)
        except native.MorzeError as exc:
            raise _native_error_to_morze(exc) from exc
        return cls(_native_client=nc, mode=gpu_mode)

    def get_into_ptr(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        rep_n: int,
        rep_w: int,
        dev_ptr: int,
        length: int,
        stream: Any | None = None,
    ) -> int:
        """Read a replicated chunk into CUDA dev_ptr.

        WARNING: Call ``evict_ptr(dev_ptr)`` before freeing that CUDA memory so
        cached RDMA memory regions are deregistered before address reuse.
        """
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        nc = self._require_open()
        try:
            return int(
                nc.get_into_ptr(
                    int(pool_id),
                    int(chunk_lo),
                    int(chunk_hi),
                    int(rep_n),
                    int(rep_w),
                    ptr,
                    nbytes,
                    _resolve_stream(stream),
                )
            )
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def get_range_into_ptr(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        offset: int,
        req_len: int,
        rep_n: int,
        rep_w: int,
        dev_ptr: int,
        length: int,
        stream: Any | None = None,
    ) -> int:
        """Read a byte range of a replicated chunk into CUDA dev_ptr.

        WARNING: Call ``evict_ptr(dev_ptr)`` before freeing that CUDA memory so
        cached RDMA memory regions are deregistered before address reuse.
        """
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if req_len < 0:
            raise ValueError("req_len must be non-negative")
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        nc = self._require_open()
        try:
            return int(
                nc.get_range_into_ptr(
                    int(pool_id),
                    int(chunk_lo),
                    int(chunk_hi),
                    int(offset),
                    int(req_len),
                    int(rep_n),
                    int(rep_w),
                    ptr,
                    nbytes,
                    _resolve_stream(stream),
                )
            )
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def put_from_ptr(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        rep_n: int,
        rep_w: int,
        dev_ptr: int,
        length: int,
        stream: Any | None = None,
    ) -> int:
        """Write length bytes from CUDA dev_ptr to a replicated chunk.

        WARNING: Call ``evict_ptr(dev_ptr)`` before freeing that CUDA memory so
        cached RDMA memory regions are deregistered before address reuse.
        """
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        nc = self._require_open()
        try:
            return int(
                nc.put_from_ptr(
                    int(pool_id),
                    int(chunk_lo),
                    int(chunk_hi),
                    int(rep_n),
                    int(rep_w),
                    ptr,
                    nbytes,
                    _resolve_stream(stream),
                )
            )
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def append_from_ptr(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        offset: int,
        rep_n: int,
        rep_w: int,
        dev_ptr: int,
        length: int,
        stream: Any | None = None,
    ) -> int:
        """Append length bytes from CUDA dev_ptr to a replicated chunk.

        WARNING: Call ``evict_ptr(dev_ptr)`` before freeing that CUDA memory so
        cached RDMA memory regions are deregistered before address reuse.
        """
        if offset < 0:
            raise ValueError("offset must be non-negative")
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        nc = self._require_open()
        try:
            return int(
                nc.append_from_ptr(
                    int(pool_id),
                    int(chunk_lo),
                    int(chunk_hi),
                    int(offset),
                    int(rep_n),
                    int(rep_w),
                    ptr,
                    nbytes,
                    _resolve_stream(stream),
                )
            )
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc


class GpuFsClient(_GpuClientBase):
    """Context-managed GPUDirect RDMA filesystem client backed by morze._native.

    In ``GpuRdmaMode.STRICT``, transfers require GPU MR registration
    (``dmabuf`` or ``nvidia-peermem``). ``GpuRdmaMode.ALLOW_HOST_STAGING``
    permits host-staged fallback without GPU MR registration.

    Closing the client (or exiting its ``with`` block) deregisters all cached
    GPU memory regions. Tensor helpers register generation-guarded weakref
    finalizers (keyed on ``untyped_storage()`` when available) that call
    ``evict_ptr(dev_ptr)`` on collection. Non-weakrefable objects emit a
    ``RuntimeWarning`` and require explicit ``evict_ptr(dev_ptr)`` or
    ``evict_after=True``. Callers passing raw device pointers must call
    ``evict_ptr(dev_ptr)`` before freeing CUDA memory.
    """

    def __init__(
        self,
        _native_client: Any,
        mode: GpuRdmaMode = GpuRdmaMode.STRICT,
    ) -> None:
        super().__init__(_native_client, mode, "GpuFsClient")

    @classmethod
    def open_anchor(
        cls,
        anchor_path: PathLikeStr,
        rdma_dev: str | None = None,
        mode: GpuRdmaMode = GpuRdmaMode.STRICT,
        allow_peermem: bool = False,
    ) -> Self:
        """Read an anchor JSON file from disk and open a GpuFsClient."""
        native = _require_native()
        path_str = _fspath_str(anchor_path, "anchor_path")
        gpu_mode = GpuRdmaMode(mode)
        try:
            kwargs: dict[str, Any] = {"rdma_dev": rdma_dev, "mode": int(gpu_mode)}
            if allow_peermem:
                kwargs["allow_peermem"] = True
            nc = native.NativeGpuFsClient.open_anchor(path_str, **kwargs)
        except native.MorzeError as exc:
            raise _native_error_to_morze(exc) from exc
        return cls(_native_client=nc, mode=gpu_mode)

    def read_into_ptr(
        self,
        path: PathLikeStr,
        dev_ptr: int,
        length: int,
        offset: int = 0,
        stream: Any | None = None,
    ) -> int:
        """Read up to length bytes from path at offset into CUDA dev_ptr.

        WARNING: Call ``evict_ptr(dev_ptr)`` before freeing that CUDA memory so
        cached RDMA memory regions are deregistered before address reuse.
        """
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
        """Append length bytes from CUDA dev_ptr to path and return new size.

        NOTE: Matches ``morze-gpu-rdma`` semantics -- appends to ``path`` rather
        than truncating or overwriting existing contents.

        WARNING: Call ``evict_ptr(dev_ptr)`` before freeing that CUDA memory so
        cached RDMA memory regions are deregistered before address reuse.
        """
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
        """Append length bytes from CUDA dev_ptr to path and return new size.

        WARNING: Call ``evict_ptr(dev_ptr)`` before freeing that CUDA memory so
        cached RDMA memory regions are deregistered before address reuse.
        """
        ptr, nbytes = _validate_ptr(dev_ptr, length)
        nc = self._require_open()
        path_str = _fspath_str(path, "path")
        try:
            return int(
                nc.append_from_ptr(path_str, ptr, nbytes, _resolve_stream(stream))
            )
        except _native_exc_type() as exc:
            raise _native_error_to_morze(exc) from exc

    def read_into_tensor(
        self,
        path: PathLikeStr,
        tensor: Any,
        offset: int = 0,
        stream: Any | None = None,
    ) -> int:
        """Read from path at offset into a contiguous duck-typed CUDA tensor."""
        ptr, nbytes = _validate_tensor(tensor)
        self._register_tensor_finalizer(tensor, ptr, nbytes)
        return self.read_into_ptr(path, ptr, nbytes, offset=offset, stream=stream)

    def write_from_tensor(
        self,
        path: PathLikeStr,
        tensor: Any,
        stream: Any | None = None,
    ) -> int:
        """Append a contiguous duck-typed CUDA tensor to path (does not truncate)."""
        ptr, nbytes = _validate_tensor(tensor)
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
        self._register_tensor_finalizer(tensor, ptr, nbytes)
        return self.append_from_ptr(path, ptr, nbytes, stream=stream)
