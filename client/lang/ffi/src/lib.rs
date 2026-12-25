//! Pure C ABI bindings for `morze-fs-client`, `morze-snode-client`, and `morze-gpu-rdma`.

mod cnode;
mod error;
mod fs;
mod fs_pool;
mod gpu;
mod snode;

#[cfg(test)]
mod tests;

pub use error::{
    morze_bytes_free, morze_last_error, MorzeBytes, MAX_FFI_BUF_BYTES,
    MORZE_ERR_ALREADY_EXISTS, MORZE_ERR_INTERNAL, MORZE_ERR_INVALID_ARG, MORZE_ERR_IO,
    MORZE_ERR_NOT_FOUND, MORZE_ERR_OFFSET_MISMATCH, MORZE_ERR_SEALED, MORZE_ERR_TIMEOUT, MORZE_OK,
};
pub use fs::{
    morze_append_close, morze_append_flush_meta, morze_append_free, morze_append_open,
    morze_append_write, morze_fs_close, morze_fs_create, morze_fs_enable_rdma, morze_fs_fsck,
    morze_fs_init_root, morze_fs_lock_file, morze_fs_mkdir, morze_fs_open_anchor,
    morze_fs_open_peers, morze_fs_read_file, morze_fs_read_into, morze_fs_read_range,
    morze_fs_readdir_json, morze_fs_reconcile_open_tail, morze_fs_rename, morze_fs_rmdir,
    morze_fs_seal_file, morze_fs_stat, morze_fs_unlink, morze_fs_unlock_file,
    morze_fs_write_append, morze_read_at, morze_read_close, morze_read_open, morze_read_size,
    MorzeAppendHandle, MorzeAppendOpts, MorzeFsClient, MorzeFsckReport, MorzeReadHandle, MorzeStat,
    MORZE_COMMIT_DEFAULT, MORZE_COMMIT_ON_SEAL_OR_ROLLOVER, MORZE_COMMIT_PER_FLUSH, MORZE_KIND_DIR,
    MORZE_KIND_FILE,
};
pub use fs_pool::{
    morze_pool_close, morze_pool_mkdir_p, morze_pool_open, morze_pool_put_file,
    morze_pool_put_file_ec, morze_pool_put_file_ulrc, morze_pool_read_range, morze_pool_readdir,
    morze_pool_reencode_file, morze_pool_reencode_file_ulrc, morze_pool_rename, morze_pool_stat,
    morze_pool_unlink, MorzeFsPool,
};
pub use gpu::{
    morze_gpu_fs_append_from_ptr, morze_gpu_fs_close, morze_gpu_fs_evict_ptr, morze_gpu_fs_open,
    morze_gpu_fs_read_into_ptr, morze_gpu_fs_write_from_ptr, morze_gpu_rdma_available,
    morze_gpu_snode_append_from_ptr, morze_gpu_snode_close, morze_gpu_snode_evict_ptr,
    morze_gpu_snode_get_into_ptr, morze_gpu_snode_get_range_into_ptr, morze_gpu_snode_open,
    morze_gpu_snode_put_from_ptr, MorzeGpuFsClient, MorzeGpuSnodeClient,
    MORZE_GPU_RDMA_ALLOW_HOST_STAGING, MORZE_GPU_RDMA_STRICT,
};
pub use snode::{
    morze_rdma_available, morze_snode_append, morze_snode_close, morze_snode_delete,
    morze_snode_enable_rdma, morze_snode_get, morze_snode_open_anchor, morze_snode_put,
    morze_snode_seal, MorzeSnodeClient,
};
