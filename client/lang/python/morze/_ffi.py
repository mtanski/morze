"""Low-level ctypes loader and C ABI declarations for libmorze_ffi.so."""

from __future__ import annotations

import ctypes
import os
from pathlib import Path
from typing import Any, List, Optional, Sequence

# Status codes matching client/lang/ffi/include/morze.h
MORZE_OK = 0
MORZE_ERR_INVALID_ARG = 1
MORZE_ERR_NOT_FOUND = 2
MORZE_ERR_ALREADY_EXISTS = 3
MORZE_ERR_SEALED = 4
MORZE_ERR_OFFSET_MISMATCH = 5
MORZE_ERR_TIMEOUT = 6
MORZE_ERR_IO = 7
MORZE_ERR_INTERNAL = 8

# Append commit modes matching client/lang/ffi/include/morze.h
MORZE_COMMIT_DEFAULT = 0
MORZE_COMMIT_PER_FLUSH = 1
MORZE_COMMIT_ON_SEAL_OR_ROLLOVER = 2

# Inode kinds matching client/lang/ffi/include/morze.h
MORZE_KIND_DIR = 0
MORZE_KIND_FILE = 1

# GPUDirect RDMA modes matching client/lang/ffi/include/morze.h
MORZE_GPU_RDMA_STRICT = 0
MORZE_GPU_RDMA_ALLOW_HOST_STAGING = 1

_LIB_NAME = "libmorze_ffi.so"
_cached_lib: Optional[ctypes.CDLL] = None


class MorzeBytes(ctypes.Structure):
    _fields_ = [
        ("ptr", ctypes.c_void_p),
        ("len", ctypes.c_size_t),
        ("cap", ctypes.c_size_t),
    ]


class MorzeStat(ctypes.Structure):
    _fields_ = [
        ("inode", ctypes.c_uint64),
        ("kind", ctypes.c_uint8),
        ("uid", ctypes.c_uint32),
        ("gid", ctypes.c_uint32),
        ("mode", ctypes.c_uint16),
        ("size", ctypes.c_uint64),
        ("ctime_ms", ctypes.c_uint64),
        ("mtime_ms", ctypes.c_uint64),
    ]


class MorzeAppendOpts(ctypes.Structure):
    _fields_ = [
        ("rep_n", ctypes.c_uint8),
        ("rep_w", ctypes.c_uint8),
        ("commit_mode", ctypes.c_uint8),
        ("max_chunk_bytes", ctypes.c_uint64),
    ]


class MorzeFsckReport(ctypes.Structure):
    _fields_ = [
        ("shards_checked", ctypes.c_size_t),
        ("inodes_checked", ctypes.c_size_t),
        ("issue_count", ctypes.c_size_t),
    ]


def candidate_library_paths() -> List[Path]:
    """Return the ordered list of paths searched for libmorze_ffi.so."""
    candidates: List[Path] = []
    env_path = os.environ.get("MORZE_FFI_LIB")
    if env_path:
        candidates.append(Path(env_path))

    # morze/_ffi.py -> morze -> python -> lang -> client -> <repo>
    repo_root = Path(__file__).resolve().parents[4]
    candidates.append(repo_root / "target" / "release" / _LIB_NAME)
    candidates.append(repo_root / "target" / "debug" / _LIB_NAME)
    return candidates


def _bind(
    lib: ctypes.CDLL,
    name: str,
    argtypes: Sequence[Any],
    restype: Any,
) -> Any:
    fn = getattr(lib, name)
    fn.argtypes = list(argtypes)
    fn.restype = restype
    return fn


def _bind_optional(
    lib: ctypes.CDLL,
    name: str,
    argtypes: Sequence[Any],
    restype: Any,
) -> Optional[Any]:
    fn = getattr(lib, name, None)
    if fn is None:
        return None
    fn.argtypes = list(argtypes)
    fn.restype = restype
    return fn


def _configure_signatures(lib: ctypes.CDLL) -> None:
    """Declare exact argtypes and restype matching morze.h."""
    c_void_p = ctypes.c_void_p
    c_char_p = ctypes.c_char_p
    c_int32 = ctypes.c_int32
    c_uint8 = ctypes.c_uint8
    c_uint32 = ctypes.c_uint32
    c_uint64 = ctypes.c_uint64
    c_size_t = ctypes.c_size_t
    p_u8 = ctypes.POINTER(c_uint8)
    p_u64 = ctypes.POINTER(c_uint64)
    p_size = ctypes.POINTER(c_size_t)
    p_bytes = ctypes.POINTER(MorzeBytes)
    p_stat = ctypes.POINTER(MorzeStat)
    p_fsck = ctypes.POINTER(MorzeFsckReport)
    p_pool = ctypes.POINTER(c_void_p)

    # Memory & error helpers
    _bind(lib, "morze_bytes_free", [MorzeBytes], None)
    _bind(lib, "morze_last_error", [], c_char_p)

    # Filesystem client lifecycle
    _bind(lib, "morze_fs_open_anchor", [c_char_p], c_void_p)
    _bind(lib, "morze_fs_open_peers", [c_char_p], c_void_p)
    _bind(lib, "morze_fs_close", [c_void_p], None)

    # Filesystem operations
    _bind(lib, "morze_fs_init_root", [c_void_p, c_uint32], c_int32)
    _bind(lib, "morze_fs_mkdir", [c_void_p, c_char_p, p_u64], c_int32)
    _bind(lib, "morze_fs_create", [c_void_p, c_char_p, p_u64], c_int32)
    _bind(lib, "morze_fs_unlink", [c_void_p, c_char_p], c_int32)
    _bind(lib, "morze_fs_rmdir", [c_void_p, c_char_p], c_int32)
    _bind(lib, "morze_fs_rename", [c_void_p, c_char_p, c_char_p], c_int32)
    _bind(lib, "morze_fs_stat", [c_void_p, c_char_p, p_stat], c_int32)
    _bind(lib, "morze_fs_readdir_json", [c_void_p, c_char_p, p_bytes], c_int32)
    _bind(
        lib,
        "morze_fs_write_append",
        [c_void_p, c_char_p, p_u8, c_size_t, p_u64],
        c_int32,
    )
    _bind(lib, "morze_fs_read_file", [c_void_p, c_char_p, p_bytes], c_int32)
    _bind(
        lib,
        "morze_fs_read_into",
        [c_void_p, c_char_p, p_u8, c_size_t, p_size],
        c_int32,
    )
    _bind(
        lib,
        "morze_fs_read_range",
        [c_void_p, c_char_p, c_uint64, p_u8, c_size_t, p_size],
        c_int32,
    )
    _bind(
        lib,
        "morze_fs_lock_file",
        [c_void_p, c_char_p, c_uint64, c_uint64, p_u64],
        c_int32,
    )
    _bind(lib, "morze_fs_unlock_file", [c_void_p, c_char_p, c_uint64], c_int32)
    _bind(lib, "morze_fs_seal_file", [c_void_p, c_char_p], c_int32)
    _bind(
        lib,
        "morze_fs_reconcile_open_tail",
        [c_void_p, c_char_p, p_u64],
        c_int32,
    )
    _bind(lib, "morze_fs_fsck", [c_void_p, p_fsck], c_int32)

    # Fast append handle
    _bind(lib, "morze_append_open", [c_void_p, c_char_p, MorzeAppendOpts], c_void_p)
    _bind(
        lib,
        "morze_append_write",
        [c_void_p, c_void_p, p_u8, c_size_t, p_u64],
        c_int32,
    )
    _bind(lib, "morze_append_flush_meta", [c_void_p, c_void_p, p_u64], c_int32)
    _bind(lib, "morze_append_close", [c_void_p, c_void_p, p_u64], c_int32)
    _bind(lib, "morze_append_free", [c_void_p], None)

    # Zero-lfsnode-RPC read handle
    _bind(lib, "morze_read_open", [c_void_p, c_char_p], c_void_p)
    _bind(lib, "morze_read_size", [c_void_p], c_uint64)
    _bind(
        lib,
        "morze_read_at",
        [c_void_p, c_void_p, c_uint64, p_u8, c_size_t, p_size],
        c_int32,
    )
    _bind(lib, "morze_read_close", [c_void_p], None)

    # Thread-safe pooled filesystem client
    _bind(lib, "morze_pool_open", [c_char_p, c_size_t, p_pool], c_int32)
    _bind(lib, "morze_pool_close", [c_void_p], None)
    _bind(
        lib,
        "morze_pool_read_range",
        [c_void_p, c_char_p, c_uint64, p_u8, c_size_t, p_size],
        c_int32,
    )
    _bind(
        lib,
        "morze_pool_put_file",
        [c_void_p, c_char_p, p_u8, c_size_t],
        c_int32,
    )
    _bind(
        lib,
        "morze_pool_put_file_ec",
        [c_void_p, c_char_p, p_u8, c_size_t, c_uint8, c_uint8, c_uint32],
        c_int32,
    )
    _bind(lib, "morze_pool_mkdir_p", [c_void_p, c_char_p], c_int32)
    _bind(lib, "morze_pool_unlink", [c_void_p, c_char_p], c_int32)
    _bind(lib, "morze_pool_rename", [c_void_p, c_char_p, c_char_p], c_int32)
    _bind(lib, "morze_pool_stat", [c_void_p, c_char_p, p_stat], c_int32)
    _bind(lib, "morze_pool_readdir", [c_void_p, c_char_p, p_bytes], c_int32)
    _bind(
        lib,
        "morze_pool_reencode_file",
        [c_void_p, c_char_p, c_uint8, c_uint8, c_uint32],
        c_int32,
    )

    # Raw snode client
    _bind(lib, "morze_snode_open_anchor", [c_char_p], c_void_p)
    _bind(lib, "morze_snode_close", [c_void_p], None)
    _bind(
        lib,
        "morze_snode_put",
        [c_void_p, c_uint32, c_uint64, c_uint64, p_u8, c_size_t, c_uint8, c_uint8],
        c_int32,
    )
    _bind(
        lib,
        "morze_snode_get",
        [c_void_p, c_uint32, c_uint64, c_uint64, c_uint8, c_uint8, p_bytes],
        c_int32,
    )
    _bind(
        lib,
        "morze_snode_append",
        [
            c_void_p,
            c_uint32,
            c_uint64,
            c_uint64,
            c_uint64,
            p_u8,
            c_size_t,
            c_uint8,
            c_uint8,
            p_u64,
        ],
        c_int32,
    )
    _bind(
        lib,
        "morze_snode_seal",
        [c_void_p, c_uint32, c_uint64, c_uint64, c_uint8, c_uint8, p_u64],
        c_int32,
    )
    _bind(
        lib,
        "morze_snode_delete",
        [c_void_p, c_uint32, c_uint64, c_uint64, c_uint8, c_uint8],
        c_int32,
    )

    # Optional RDMA / GPUDirect RDMA extension symbols (if compiled in)
    _bind_optional(lib, "morze_rdma_available", [], c_int32)
    _bind_optional(lib, "morze_gpu_rdma_available", [], c_int32)
    _bind_optional(
        lib,
        "morze_fs_enable_rdma",
        [c_void_p, c_char_p, c_int32, c_size_t],
        c_int32,
    )
    _bind_optional(
        lib,
        "morze_snode_enable_rdma",
        [c_void_p, c_char_p, c_int32, c_size_t],
        c_int32,
    )
    _bind_optional(
        lib,
        "morze_gpu_fs_open",
        [c_char_p, c_char_p, c_uint8],
        c_void_p,
    )
    _bind_optional(lib, "morze_gpu_fs_free", [c_void_p], None)
    _bind_optional(
        lib,
        "morze_gpu_fs_read_into_ptr",
        [c_void_p, c_char_p, c_uint64, c_size_t, c_void_p, c_void_p, p_size],
        c_int32,
    )
    _bind_optional(
        lib,
        "morze_gpu_fs_write_from_ptr",
        [c_void_p, c_char_p, c_void_p, c_size_t, c_void_p],
        c_int32,
    )
    _bind_optional(
        lib,
        "morze_gpu_fs_append_from_ptr",
        [c_void_p, c_char_p, c_void_p, c_size_t, c_void_p, p_u64],
        c_int32,
    )


def load_library() -> ctypes.CDLL:
    """Load and cache libmorze_ffi.so, configuring all C ABI signatures."""
    global _cached_lib
    if _cached_lib is not None:
        return _cached_lib

    errors: List[str] = []
    for path in candidate_library_paths():
        if not path.is_file():
            errors.append(f"{path}: not found")
            continue
        try:
            lib = ctypes.CDLL(str(path))
            _configure_signatures(lib)
            _cached_lib = lib
            return lib
        except OSError as exc:
            errors.append(f"{path}: {exc}")

    detail = "; ".join(errors) if errors else "no candidate paths"
    raise OSError(f"failed to load {_LIB_NAME} ({detail})")


def library_available() -> bool:
    """Return True if libmorze_ffi.so can be loaded."""
    try:
        load_library()
        return True
    except OSError:
        return False


def last_error(lib: Optional[ctypes.CDLL] = None) -> str:
    """Return the thread-local error message from morze_last_error()."""
    if lib is None:
        lib = load_library()
    raw = lib.morze_last_error()
    if not raw:
        return ""
    return raw.decode("utf-8", errors="replace")


def take_bytes(lib: ctypes.CDLL, buf: MorzeBytes) -> bytes:
    """Copy a MorzeBytes buffer into Python bytes and free the C allocation."""
    try:
        if not buf.ptr or buf.len == 0:
            return b""
        return ctypes.string_at(buf.ptr, buf.len)
    finally:
        lib.morze_bytes_free(buf)
