#ifndef MORZE_H
#define MORZE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Thread-safety and lifetime contract:
 * - Handles (MorzeFsClient, MorzeAppendHandle, MorzeReadHandle,
 *   MorzeSnodeClient, MorzeGpuFsClient, MorzeGpuSnodeClient) are NOT
 *   thread-safe. Do not call functions on the same handle concurrently from
 *   multiple threads without external synchronization (for example, a mutex).
 * - MorzeFsPool IS thread-safe and may be shared across threads.
 * - MorzeAppendHandle and MorzeReadHandle borrow the MorzeFsClient passed to
 *   their operations. Do not call morze_fs_close(fs) concurrently with or
 *   before finishing operations on handles associated with that fs.
 * - morze_last_error() returns a pointer to a thread-local, null-terminated
 *   UTF-8 string owned by the library. Do not free it. The returned buffer is
 *   invalidated or overwritten by the next FFI call on the same thread (and
 *   cleared on success), so copy it immediately after a failure if needed.
 * - Buffer lengths passed across the C ABI must not exceed MORZE_MAX_FFI_BUF_BYTES
 *   (64 MiB). Larger lengths fail with MORZE_ERR_INVALID_ARG before allocation.
 * - MorzeBytes values returned by the library must be freed with
 *   morze_bytes_free(). Passing a zeroed/null MorzeBytes is a no-op.
 * - Closing or freeing a NULL handle is a no-op. morze_append_close() always
 *   takes ownership of and frees `h`, even when it returns an error.
 */

/* Maximum permitted FFI host buffer length (64 MiB, matching MAX_GPU_STAGE_BYTES). */
#define MORZE_MAX_FFI_BUF_BYTES ((size_t)(64u * 1024u * 1024u))

/* Status codes */
enum {
    MORZE_OK = 0,
    MORZE_ERR_INVALID_ARG = 1,
    MORZE_ERR_NOT_FOUND = 2,
    MORZE_ERR_ALREADY_EXISTS = 3,
    MORZE_ERR_SEALED = 4,
    MORZE_ERR_OFFSET_MISMATCH = 5,
    MORZE_ERR_TIMEOUT = 6,
    MORZE_ERR_IO = 7,
    MORZE_ERR_INTERNAL = 8
};

/* Append commit modes */
enum {
    MORZE_COMMIT_DEFAULT = 0,
    MORZE_COMMIT_PER_FLUSH = 1,
    MORZE_COMMIT_ON_SEAL_OR_ROLLOVER = 2
};

/* Inode kinds */
enum {
    MORZE_KIND_DIR = 0,
    MORZE_KIND_FILE = 1
};

/* GPUDirect RDMA modes */
enum {
    MORZE_GPU_RDMA_STRICT = 0,
    MORZE_GPU_RDMA_ALLOW_HOST_STAGING = 1
};

typedef struct MorzeFsClient MorzeFsClient;
typedef struct MorzeFsPool MorzeFsPool;
typedef struct MorzeAppendHandle MorzeAppendHandle;
typedef struct MorzeReadHandle MorzeReadHandle;
typedef struct MorzeSnodeClient MorzeSnodeClient;
typedef struct MorzeGpuFsClient MorzeGpuFsClient;
typedef struct MorzeGpuSnodeClient MorzeGpuSnodeClient;

typedef struct MorzeBytes {
    uint8_t* ptr;
    size_t len;
    size_t cap;
} MorzeBytes;

typedef struct MorzeStat {
    uint64_t inode;
    uint8_t kind;
    uint32_t uid;
    uint32_t gid;
    uint16_t mode;
    uint64_t size;
    uint64_t ctime_ms;
    uint64_t mtime_ms;
} MorzeStat;

typedef struct MorzeAppendOpts {
    uint8_t rep_n;
    uint8_t rep_w;
    uint8_t commit_mode;
    uint64_t max_chunk_bytes;
} MorzeAppendOpts;

typedef struct MorzeFsckReport {
    size_t shards_checked;
    size_t inodes_checked;
    size_t issue_count;
} MorzeFsckReport;

/* Memory & error helpers */
void morze_bytes_free(MorzeBytes buf);
const char* morze_last_error(void);

/* Filesystem client lifecycle */
MorzeFsClient* morze_fs_open_anchor(const char* anchor_path);
MorzeFsClient* morze_fs_open_peers(const char* peers_csv);
void morze_fs_close(MorzeFsClient* fs);

/* Filesystem operations */
int32_t morze_fs_init_root(MorzeFsClient* fs, uint32_t meta_pool_id);
int32_t morze_fs_mkdir(MorzeFsClient* fs, const char* path, uint64_t* out_inode);
int32_t morze_fs_create(MorzeFsClient* fs, const char* path, uint64_t* out_inode);
int32_t morze_fs_unlink(MorzeFsClient* fs, const char* path);
int32_t morze_fs_rmdir(MorzeFsClient* fs, const char* path);
int32_t morze_fs_rename(MorzeFsClient* fs, const char* src, const char* dst);
int32_t morze_fs_stat(MorzeFsClient* fs, const char* path, MorzeStat* out_stat);
int32_t morze_fs_readdir_json(MorzeFsClient* fs, const char* path, MorzeBytes* out_json);
int32_t morze_fs_write_append(MorzeFsClient* fs, const char* path, const uint8_t* data, size_t len, uint64_t* out_size);
int32_t morze_fs_read_file(MorzeFsClient* fs, const char* path, MorzeBytes* out_bytes);
int32_t morze_fs_read_into(MorzeFsClient* fs, const char* path, uint8_t* dst, size_t dst_cap, size_t* out_len);
int32_t morze_fs_read_range(MorzeFsClient* fs, const char* path, uint64_t offset, uint8_t* dst, size_t len, size_t* out_read);
int32_t morze_fs_lock_file(MorzeFsClient* fs, const char* path, uint64_t owner_id, uint64_t ttl_ms, uint64_t* out_epoch);
int32_t morze_fs_unlock_file(MorzeFsClient* fs, const char* path, uint64_t owner_id, uint64_t lease_epoch);
int32_t morze_fs_seal_file(MorzeFsClient* fs, const char* path);
int32_t morze_fs_reconcile_open_tail(MorzeFsClient* fs, const char* path, uint64_t* out_size);
int32_t morze_fs_fsck(MorzeFsClient* fs, MorzeFsckReport* out_report);

/* Fast append handle */
MorzeAppendHandle* morze_append_open(MorzeFsClient* fs, const char* path, MorzeAppendOpts opts);
int32_t morze_append_write(MorzeAppendHandle* h, MorzeFsClient* fs, const uint8_t* data, size_t len, uint64_t* out_offset);
int32_t morze_append_flush_meta(MorzeAppendHandle* h, MorzeFsClient* fs, uint64_t* out_offset);
int32_t morze_append_close(MorzeAppendHandle* h, MorzeFsClient* fs, uint64_t* out_offset);
void morze_append_free(MorzeAppendHandle* h);

/* Zero-lfsnode-RPC read handle */
MorzeReadHandle* morze_read_open(MorzeFsClient* fs, const char* path);
uint64_t morze_read_size(const MorzeReadHandle* h);
int32_t morze_read_at(const MorzeReadHandle* h, MorzeFsClient* fs, uint64_t offset, uint8_t* dst, size_t len, size_t* out_read);
void morze_read_close(MorzeReadHandle* h);

/* Thread-safe pooled filesystem client (immutable extent cache) */
int32_t morze_pool_open(const char* anchor_path, size_t max_clients, MorzeFsPool** out_pool);
void morze_pool_close(MorzeFsPool* pool);
int32_t morze_pool_read_range(MorzeFsPool* pool, const char* path, uint64_t offset, uint8_t* dst, size_t len, size_t* out_read);
int32_t morze_pool_put_file(MorzeFsPool* pool, const char* path, const uint8_t* data, size_t len);
int32_t morze_pool_put_file_ec(MorzeFsPool* pool, const char* path, const uint8_t* data, size_t len, uint8_t k, uint8_t m, uint32_t stripe_unit);
int32_t morze_pool_put_file_ulrc(MorzeFsPool* pool, const char* path, const uint8_t* data, size_t len, uint8_t k, uint8_t l, uint8_t g, uint32_t stripe_unit);
int32_t morze_pool_mkdir_p(MorzeFsPool* pool, const char* path);
int32_t morze_pool_unlink(MorzeFsPool* pool, const char* path);
int32_t morze_pool_rename(MorzeFsPool* pool, const char* src, const char* dst);
int32_t morze_pool_stat(MorzeFsPool* pool, const char* path, MorzeStat* out_stat);
int32_t morze_pool_readdir(MorzeFsPool* pool, const char* path, MorzeBytes* out_json);
int32_t morze_pool_reencode_file(MorzeFsPool* pool, const char* path, uint8_t k, uint8_t m, uint32_t stripe_unit);
int32_t morze_pool_reencode_file_ulrc(MorzeFsPool* pool, const char* path, uint8_t k, uint8_t l, uint8_t g, uint32_t stripe_unit);

/* Raw snode client */
MorzeSnodeClient* morze_snode_open_anchor(const char* anchor_path);
void morze_snode_close(MorzeSnodeClient* sc);
int32_t morze_snode_put(MorzeSnodeClient* sc, uint32_t pool_id, uint64_t chunk_lo, uint64_t chunk_hi, const uint8_t* data, size_t len, uint8_t rep_n, uint8_t rep_w);
int32_t morze_snode_get(MorzeSnodeClient* sc, uint32_t pool_id, uint64_t chunk_lo, uint64_t chunk_hi, uint8_t rep_n, uint8_t rep_w, MorzeBytes* out_bytes);
int32_t morze_snode_append(MorzeSnodeClient* sc, uint32_t pool_id, uint64_t chunk_lo, uint64_t chunk_hi, uint64_t offset, const uint8_t* data, size_t len, uint8_t rep_n, uint8_t rep_w, uint64_t* out_new_len);
int32_t morze_snode_seal(MorzeSnodeClient* sc, uint32_t pool_id, uint64_t chunk_lo, uint64_t chunk_hi, uint8_t rep_n, uint8_t rep_w, uint64_t* out_len);
int32_t morze_snode_delete(MorzeSnodeClient* sc, uint32_t pool_id, uint64_t chunk_lo, uint64_t chunk_hi, uint8_t rep_n, uint8_t rep_w);

/* RDMA and GPUDirect RDMA capability and controls */
int32_t morze_rdma_available(void);
int32_t morze_gpu_rdma_available(void);
int32_t morze_fs_enable_rdma(MorzeFsClient* client, const char* dev_name, int32_t gid_index, size_t threshold_bytes);
int32_t morze_snode_enable_rdma(MorzeSnodeClient* client, const char* dev_name, int32_t gid_index, size_t threshold_bytes);

/* GPUDirect RDMA snode client */
MorzeGpuSnodeClient* morze_gpu_snode_open(const char* anchor_json, const char* rdma_dev, uint8_t gpu_mode, uint8_t allow_peermem);
int32_t morze_gpu_snode_close(MorzeGpuSnodeClient* client);
int32_t morze_gpu_snode_get_into_ptr(MorzeGpuSnodeClient* client, uint32_t pool_id, uint64_t chunk_lo, uint64_t chunk_hi, uint8_t rep_n, uint8_t rep_w, void* gpu_dev_ptr, size_t len, void* cuda_stream, size_t* out_bytes_read);
int32_t morze_gpu_snode_get_range_into_ptr(MorzeGpuSnodeClient* client, uint32_t pool_id, uint64_t chunk_lo, uint64_t chunk_hi, uint64_t offset, uint32_t req_len, uint8_t rep_n, uint8_t rep_w, void* gpu_dev_ptr, size_t len, void* cuda_stream, size_t* out_bytes_read);
int32_t morze_gpu_snode_put_from_ptr(MorzeGpuSnodeClient* client, uint32_t pool_id, uint64_t chunk_lo, uint64_t chunk_hi, uint8_t rep_n, uint8_t rep_w, const void* gpu_dev_ptr, size_t len, void* cuda_stream);
int32_t morze_gpu_snode_append_from_ptr(MorzeGpuSnodeClient* client, uint32_t pool_id, uint64_t chunk_lo, uint64_t chunk_hi, uint64_t offset, uint8_t rep_n, uint8_t rep_w, const void* gpu_dev_ptr, size_t len, void* cuda_stream, uint64_t* out_new_len);
int32_t morze_gpu_snode_evict_ptr(MorzeGpuSnodeClient* client, uint64_t dev_ptr, size_t* out_evicted);

/* GPUDirect RDMA filesystem client */
MorzeGpuFsClient* morze_gpu_fs_open(const char* anchor_json, const char* rdma_dev, uint8_t gpu_mode, uint8_t allow_peermem);
int32_t morze_gpu_fs_close(MorzeGpuFsClient* client);
int32_t morze_gpu_fs_read_into_ptr(MorzeGpuFsClient* client, const char* path, uint64_t offset, size_t len, void* gpu_dev_ptr, void* cuda_stream, size_t* out_bytes_read);
int32_t morze_gpu_fs_write_from_ptr(MorzeGpuFsClient* client, const char* path, const void* gpu_dev_ptr, size_t len, void* cuda_stream);
int32_t morze_gpu_fs_append_from_ptr(MorzeGpuFsClient* client, const char* path, const void* gpu_dev_ptr, size_t len, void* cuda_stream, uint64_t* out_new_size);
int32_t morze_gpu_fs_evict_ptr(MorzeGpuFsClient* client, uint64_t dev_ptr, size_t* out_evicted);

#ifdef __cplusplus
}
#endif

#endif /* MORZE_H */
