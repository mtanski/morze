"""RDMA/GPUDirect PyTorch state_dict checkpointing for Morze LFS.

Transfers are direct GPU-to-HCA only when the underlying ``GpuFsClient`` is
opened in ``GpuRdmaMode.STRICT`` mode with ``dmabuf`` or ``nvidia-peermem``
available; ``GpuRdmaMode.ALLOW_HOST_STAGING`` permits host-staged fallback
without GPU MR registration.

This module never imports ``torch`` at import time. It operates on duck-typed
contiguous CUDA tensors exposing ``data_ptr()``, ``numel()``,
``element_size()``, ``is_cuda``, ``dtype``, and ``shape``.

Call ``evict_state_dict(gpu_fs, state_dict)`` (or pass ``evict_after=True``)
before freeing CUDA tensors whose device pointers may be reused immediately.
"""

import json
from collections.abc import Mapping
from typing import Any
import warnings

from .client import MORZE_ERR_ALREADY_EXISTS, MorzeError, PathLikeStr, _fspath_str
from .gpu import _validate_tensor

FORMAT_V1 = "morze-tensor-ckpt-v1"
WEIGHTS_FILENAME = "weights.bin"
MANIFEST_FILENAME = "manifest.json"


def _normalize_dir(checkpoint_dir: PathLikeStr) -> str:
    raw = _fspath_str(checkpoint_dir, "checkpoint_dir")
    if raw == "":
        raise ValueError("checkpoint_dir must not be empty")
    if raw == "/":
        return "/"
    return raw.rstrip("/")


def _join_path(base_dir: str, name: str) -> str:
    if base_dir == "/":
        return f"/{name}"
    return f"{base_dir}/{name}"


def _ensure_dir(fs: Any, path: str) -> None:
    if path == "/":
        return
    parts = [p for p in path.split("/") if p]
    cur = ""
    for part in parts:
        cur = f"{cur}/{part}"
        try:
            fs.mkdir(cur)
        except FileExistsError:
            continue
        except MorzeError as exc:
            if exc.code == MORZE_ERR_ALREADY_EXISTS or "exist" in str(exc).lower():
                continue
            raise


def _validate_ckpt_tensor(name: str, tensor: Any) -> tuple[int, str, list[int]]:
    try:
        _ptr, nbytes = _validate_tensor(tensor)
    except (TypeError, ValueError) as exc:
        raise type(exc)(f"tensor {name!r}: {exc}") from exc
    if not hasattr(tensor, "dtype"):
        raise TypeError(f"tensor {name!r} is missing required attribute: dtype")
    if not hasattr(tensor, "shape"):
        raise TypeError(f"tensor {name!r} is missing required attribute: shape")
    dtype_str = str(tensor.dtype)
    shape_list = [int(dim) for dim in tensor.shape]
    return nbytes, dtype_str, shape_list


def evict_state_dict(gpu_fs: Any, state_dict: Mapping[str, Any]) -> int:
    """Evict cached GPU memory regions for all non-empty tensors in state_dict."""
    evicted = 0
    seen_ptrs: set[int] = set()
    evict_ptr_fn = getattr(gpu_fs, "evict_ptr", None)
    evict_tensor_fn = getattr(gpu_fs, "evict_tensor", None)
    if evict_ptr_fn is None and evict_tensor_fn is None:
        return 0
    for tensor in state_dict.values():
        ptr, nbytes = _validate_tensor(tensor)
        if nbytes == 0 or ptr == 0 or ptr in seen_ptrs:
            continue
        seen_ptrs.add(ptr)
        if evict_ptr_fn is not None:
            evicted += int(evict_ptr_fn(ptr))
        elif evict_tensor_fn is not None:
            evicted += int(evict_tensor_fn(tensor))
    return evicted


def save_state_dict(
    fs: Any,
    gpu_fs: Any,
    checkpoint_dir: PathLikeStr,
    state_dict: Mapping[str, Any],
    stream: Any | None = None,
    *,
    evict_after: bool = False,
) -> dict[str, Any]:
    """Save a mapping of contiguous CUDA tensors to Morze LFS via ``gpu_fs``."""
    base_dir = _normalize_dir(checkpoint_dir)
    _ensure_dir(fs, base_dir)

    weights_path = _join_path(base_dir, WEIGHTS_FILENAME)
    manifest_path = _join_path(base_dir, MANIFEST_FILENAME)

    fs.create(weights_path)

    tensors_meta: dict[str, dict[str, Any]] = {}
    offset = 0
    touched: dict[str, Any] = {}
    active_exc = False
    try:
        for name, tensor in state_dict.items():
            nbytes, dtype_str, shape_list = _validate_ckpt_tensor(name, tensor)
            if nbytes > 0:
                touched[name] = tensor
                gpu_fs.append_from_tensor(weights_path, tensor, stream=stream)
            tensors_meta[name] = {
                "dtype": dtype_str,
                "shape": shape_list,
                "offset": offset,
                "nbytes": nbytes,
            }
            offset += nbytes
    except BaseException:
        active_exc = True
        raise
    finally:
        if evict_after and touched:
            if active_exc:
                try:
                    evict_state_dict(gpu_fs, touched)
                except Exception as evict_exc:
                    warnings.warn(
                        f"evict_state_dict failed while unwinding transfer error: {evict_exc}",
                        RuntimeWarning,
                        stacklevel=2,
                    )
            else:
                evict_state_dict(gpu_fs, touched)

    manifest: dict[str, Any] = {
        "format": FORMAT_V1,
        "tensors": tensors_meta,
    }
    manifest_bytes = json.dumps(manifest, sort_keys=True).encode("utf-8")
    fs.create(manifest_path)
    fs.write_append(manifest_path, manifest_bytes)
    return manifest


def load_state_dict(
    fs: Any,
    gpu_fs: Any,
    checkpoint_dir: PathLikeStr,
    target_state_dict: Mapping[str, Any],
    stream: Any | None = None,
    *,
    evict_after: bool = False,
) -> int:
    """Load tensors from Morze LFS into live GPU target tensors via ``gpu_fs``.

    Validates format, keys, ``dtype``, ``shape``, and ``nbytes`` before
    issuing any ``gpu_fs.read_into_tensor`` calls so mismatches fail cleanly
    without partial overwrites.
    """
    base_dir = _normalize_dir(checkpoint_dir)
    weights_path = _join_path(base_dir, WEIGHTS_FILENAME)
    manifest_path = _join_path(base_dir, MANIFEST_FILENAME)

    raw_manifest = fs.read_file(manifest_path)
    try:
        manifest = json.loads(raw_manifest.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(
            f"invalid manifest JSON at {manifest_path!r}: {exc}"
        ) from exc

    if not isinstance(manifest, dict):
        raise ValueError(f"manifest at {manifest_path!r} must be a JSON object")
    fmt = manifest.get("format")
    if fmt != FORMAT_V1:
        raise ValueError(
            f"unsupported checkpoint format at {manifest_path!r}: "
            f"expected {FORMAT_V1!r}, got {fmt!r}"
        )
    tensors_meta = manifest.get("tensors")
    if not isinstance(tensors_meta, dict):
        raise ValueError(
            f"manifest at {manifest_path!r} is missing 'tensors' object"
        )

    expected_keys = set(target_state_dict.keys())
    found_keys = set(tensors_meta.keys())
    if expected_keys != found_keys:
        missing = sorted(expected_keys - found_keys)
        unexpected = sorted(found_keys - expected_keys)
        raise ValueError(
            f"checkpoint key mismatch: missing={missing}, unexpected={unexpected}"
        )

    weights_size = int(fs.stat(weights_path)["size"])
    if weights_size < 0:
        raise ValueError(f"negative weights.bin size: {weights_size}")

    plan: list[tuple[str, Any, int, int]] = []
    for name, entry in tensors_meta.items():
        if not isinstance(entry, dict):
            raise ValueError(f"manifest entry for {name!r} must be a JSON object")
        for field in ("dtype", "shape", "offset", "nbytes"):
            if field not in entry:
                raise ValueError(
                    f"manifest entry for {name!r} is missing field {field!r}"
                )

        tensor = target_state_dict[name]
        nbytes, dtype_str, shape_list = _validate_ckpt_tensor(name, tensor)

        entry_dtype = entry["dtype"]
        if dtype_str != entry_dtype:
            raise ValueError(
                f"dtype mismatch for {name!r}: "
                f"checkpoint={entry_dtype!r}, target={dtype_str!r}"
            )
        entry_shape = [int(dim) for dim in entry["shape"]]
        if shape_list != entry_shape:
            raise ValueError(
                f"shape mismatch for {name!r}: "
                f"checkpoint={entry_shape}, target={shape_list}"
            )
        entry_nbytes = int(entry["nbytes"])
        if entry_nbytes < 0 or nbytes != entry_nbytes:
            raise ValueError(
                f"nbytes mismatch for {name!r}: "
                f"checkpoint={entry_nbytes}, target={nbytes}"
            )
        entry_offset = int(entry["offset"])
        if entry_offset < 0:
            raise ValueError(
                f"negative offset for {name!r}: {entry_offset}"
            )
        if entry_offset + entry_nbytes > weights_size:
            raise ValueError(
                f"tensor {name!r} range [{entry_offset}, {entry_offset + entry_nbytes}) "
                f"exceeds weights.bin size ({weights_size})"
            )
        plan.append((name, tensor, entry_offset, entry_nbytes))

    plan.sort(key=lambda item: item[2])

    total_bytes = 0
    touched: dict[str, Any] = {}
    active_exc = False
    try:
        for name, tensor, entry_offset, entry_nbytes in plan:
            if entry_nbytes == 0:
                continue
            touched[name] = tensor
            read_bytes = int(
                gpu_fs.read_into_tensor(
                    weights_path, tensor, offset=entry_offset, stream=stream
                )
            )
            if read_bytes != entry_nbytes:
                raise ValueError(
                    f"short read for {name!r}: "
                    f"expected={entry_nbytes}, read={read_bytes}"
                )
            total_bytes += read_bytes
    except BaseException:
        active_exc = True
        raise
    finally:
        if evict_after and touched:
            if active_exc:
                try:
                    evict_state_dict(gpu_fs, touched)
                except Exception as evict_exc:
                    warnings.warn(
                        f"evict_state_dict failed while unwinding transfer error: {evict_exc}",
                        RuntimeWarning,
                        stacklevel=2,
                    )
            else:
                evict_state_dict(gpu_fs, touched)

    return total_bytes


__all__ = [
    "FORMAT_V1",
    "MANIFEST_FILENAME",
    "WEIGHTS_FILENAME",
    "evict_state_dict",
    "load_state_dict",
    "save_state_dict",
]
