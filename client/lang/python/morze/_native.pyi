"""Type stubs for the native PyO3 extension module morze._native."""

from typing import Self

type BufferLike = bytes | bytearray | memoryview

class MorzeError(Exception): ...
class MorzeInvalidArgError(MorzeError): ...
class MorzeNotFoundError(MorzeError): ...
class MorzeAlreadyExistsError(MorzeError): ...
class MorzeSealedError(MorzeError): ...
class MorzeOffsetMismatchError(MorzeError): ...
class MorzeTimeoutError(MorzeError): ...
class MorzeIoError(MorzeError): ...
class MorzeInternalError(MorzeError): ...

CODE_OFFSET_MISMATCH: int
MAX_GPU_STAGE_BYTES: int

def rdma_available() -> bool: ...
def gpu_rdma_available() -> bool: ...

class NativeFsClient:
    @staticmethod
    def open_anchor(path: str) -> NativeFsClient: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        traceback: object | None,
    ) -> None: ...
    def mkdir(self, path: str) -> int: ...
    def create(self, path: str, data: BufferLike | None = None) -> int: ...
    def write_append(self, path: str, data: BufferLike) -> int: ...
    def read_file(self, path: str) -> bytes: ...
    def read_range(self, path: str, offset: int, len: int) -> bytes: ...
    def stat(self, path: str) -> dict[str, int]: ...
    def listdir(self, path: str) -> list[str]: ...
    def rename(self, src: str, dst: str) -> None: ...
    def unlink(self, path: str) -> None: ...
    def rmdir(self, path: str) -> None: ...
    def lock_file(self, path: str, owner_id: int, ttl_ms: int) -> int: ...
    def unlock_file(self, path: str, owner_id: int, lease_epoch: int) -> None: ...
    def seal_file(self, path: str) -> None: ...
    def enable_rdma(
        self,
        dev_name: str,
        gid_index: int | None = None,
        threshold_bytes: int | None = None,
    ) -> None: ...

class NativeGpuSnodeClient:
    @staticmethod
    def open_anchor(
        anchor_path: str,
        rdma_dev: str | None = None,
        mode: int = 0,
        allow_peermem: bool = False,
    ) -> NativeGpuSnodeClient: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        traceback: object | None,
    ) -> None: ...
    def get_into_ptr(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        rep_n: int,
        rep_w: int,
        dev_ptr: int,
        len: int,
        stream: int | None = None,
    ) -> int: ...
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
        len: int,
        stream: int | None = None,
    ) -> int: ...
    def put_from_ptr(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        rep_n: int,
        rep_w: int,
        dev_ptr: int,
        len: int,
        stream: int | None = None,
    ) -> int: ...
    def append_from_ptr(
        self,
        pool_id: int,
        chunk_lo: int,
        chunk_hi: int,
        offset: int,
        rep_n: int,
        rep_w: int,
        dev_ptr: int,
        len: int,
        stream: int | None = None,
    ) -> int: ...
    def evict_ptr(self, dev_ptr: int) -> int: ...

class NativeGpuFsClient:
    @staticmethod
    def open_anchor(
        anchor_path: str,
        rdma_dev: str | None = None,
        mode: int = 0,
        allow_peermem: bool = False,
    ) -> NativeGpuFsClient: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        traceback: object | None,
    ) -> None: ...
    def read_into_ptr(
        self,
        path: str,
        offset: int,
        len: int,
        dev_ptr: int,
        stream: int | None = None,
    ) -> int: ...
    def write_from_ptr(
        self,
        path: str,
        dev_ptr: int,
        len: int,
        stream: int | None = None,
    ) -> int: ...
    def append_from_ptr(
        self,
        path: str,
        dev_ptr: int,
        len: int,
        stream: int | None = None,
    ) -> int: ...
    def evict_ptr(self, dev_ptr: int) -> int: ...
