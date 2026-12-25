//! Unit tests for C ABI validation, panic guards, protection parsing, and GPU MR eviction.

use std::ffi::{c_char, CStr, CString};
use std::ptr;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::thread;

use cnode::map::ProtectionSpec;
use cnode::wire::{Anchor, AnchorPeer};
use lfsnode::model::AppendCommitMode;
use morze_fs_client::{FsClientError, FsClientPool};
use morze_gpu_rdma::{GpuRdmaError, GpuRdmaMode};
use morze_snode_client::SnodeClientError;
use shinkansen::rpc::dispatch::CODE_NOT_FOUND;

use crate::cnode::{
    chunk_id_from_parts, ec_protection, parse_gpu_mode, parse_peers_csv, parse_rdma_client_config,
    protection_from_rep, ulrc_protection,
};
use crate::error::{
    map_fs_err, map_gpu_err, map_snode_err, run_i32, run_ptr, run_val, run_void, slice_arg,
    validate_buf_len, validate_gpu_len, validate_gpu_ptr, validate_mut_buf, MorzeBytes,
    MAX_FFI_BUF_BYTES, MORZE_ERR_INTERNAL, MORZE_ERR_INVALID_ARG,
    MORZE_ERR_IO, MORZE_ERR_NOT_FOUND, MORZE_ERR_SEALED, MORZE_OK,
};
use crate::fs::{
    map_append_opts, morze_append_close, morze_append_free, morze_fs_close, morze_fs_init_root,
    morze_fs_lock_file, morze_fs_mkdir, morze_fs_open_anchor, morze_fs_open_peers,
    morze_fs_read_into, morze_fs_read_range, morze_fs_unlock_file, morze_read_at,
    morze_read_close, morze_read_open, morze_read_size, MorzeAppendOpts, MORZE_COMMIT_DEFAULT,
    MORZE_COMMIT_ON_SEAL_OR_ROLLOVER, MORZE_COMMIT_PER_FLUSH,
};
use crate::fs_pool::{
    morze_pool_close, morze_pool_mkdir_p, morze_pool_put_file_ec, morze_pool_put_file_ulrc,
    morze_pool_readdir, morze_pool_reencode_file_ulrc, morze_pool_rename, morze_pool_stat,
    morze_pool_unlink, register_pool, MorzeFsPool, PoolGuard,
};
use crate::gpu::{
    morze_gpu_fs_append_from_ptr, morze_gpu_fs_close, morze_gpu_fs_evict_ptr, morze_gpu_fs_open,
    morze_gpu_fs_read_into_ptr, morze_gpu_fs_write_from_ptr, morze_gpu_snode_append_from_ptr,
    morze_gpu_snode_close, morze_gpu_snode_evict_ptr, morze_gpu_snode_get_into_ptr,
    morze_gpu_snode_get_range_into_ptr, morze_gpu_snode_open, morze_gpu_snode_put_from_ptr,
    MORZE_GPU_RDMA_ALLOW_HOST_STAGING, MORZE_GPU_RDMA_STRICT,
};
use crate::snode::{
    morze_rdma_available, morze_snode_close, morze_snode_delete, morze_snode_get,
    morze_snode_open_anchor, morze_snode_put,
};
use crate::{morze_bytes_free, morze_last_error};

fn last_error_str() -> String {
    unsafe { CStr::from_ptr(morze_last_error()) }
        .to_string_lossy()
        .into_owned()
}

#[test]
fn test_null_pointer_safety_and_error_strings() {
    unsafe {
        assert!(morze_fs_open_anchor(ptr::null()).is_null());
        assert!(last_error_str().contains("anchor_path"));

        assert!(morze_fs_open_peers(ptr::null()).is_null());
        assert!(last_error_str().contains("peers_csv"));

        assert!(morze_snode_open_anchor(ptr::null()).is_null());
        assert!(last_error_str().contains("anchor_path"));

        assert_eq!(morze_fs_init_root(ptr::null_mut(), 1), MORZE_ERR_INVALID_ARG);
        assert!(last_error_str().contains("fs"));

        assert_eq!(
            morze_fs_mkdir(ptr::null_mut(), ptr::null(), ptr::null_mut()),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_fs_read_into(
                ptr::null_mut(),
                ptr::null(),
                ptr::null_mut(),
                0,
                ptr::null_mut()
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_append_close(ptr::null_mut(), ptr::null_mut(), ptr::null_mut()),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_snode_put(ptr::null_mut(), 1, 0, 0, ptr::null(), 0, 3, 2),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_snode_get(ptr::null_mut(), 1, 0, 0, 3, 2, ptr::null_mut()),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_snode_delete(ptr::null_mut(), 1, 0, 0, 3, 2),
            MORZE_ERR_INVALID_ARG
        );
        assert!(morze_read_open(ptr::null_mut(), ptr::null()).is_null());
        assert_eq!(morze_read_size(ptr::null()), 0);
        assert_eq!(
            morze_read_at(
                ptr::null(),
                ptr::null_mut(),
                0,
                ptr::null_mut(),
                0,
                ptr::null_mut()
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_fs_read_range(
                ptr::null_mut(),
                ptr::null(),
                0,
                ptr::null_mut(),
                0,
                ptr::null_mut()
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_fs_lock_file(ptr::null_mut(), ptr::null(), 1, 1000, ptr::null_mut()),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_fs_unlock_file(ptr::null_mut(), ptr::null(), 1, 1),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_pool_put_file_ec(ptr::null_mut(), ptr::null(), ptr::null(), 0, 5, 2, 4096),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_pool_put_file_ulrc(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                16,
                2,
                3,
                4096
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_pool_reencode_file_ulrc(ptr::null_mut(), ptr::null(), 16, 2, 3, 4096),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_pool_mkdir_p(ptr::null_mut(), ptr::null()),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_pool_unlink(ptr::null_mut(), ptr::null()),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_pool_rename(ptr::null_mut(), ptr::null(), ptr::null()),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_pool_stat(ptr::null_mut(), ptr::null(), ptr::null_mut()),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_pool_readdir(ptr::null_mut(), ptr::null(), ptr::null_mut()),
            MORZE_ERR_INVALID_ARG
        );

        morze_fs_close(ptr::null_mut());
        morze_append_free(ptr::null_mut());
        morze_read_close(ptr::null_mut());
        morze_snode_close(ptr::null_mut());
        assert_eq!(morze_gpu_fs_close(ptr::null_mut()), MORZE_OK);
        assert_eq!(morze_gpu_snode_close(ptr::null_mut()), MORZE_OK);
    }
    assert_eq!(morze_rdma_available(), 1);
}

#[test]
fn test_oversized_buffer_lengths_rejected() {
    assert_eq!(MAX_FFI_BUF_BYTES, 64 * 1024 * 1024);
    assert!(validate_buf_len(0, "buf").is_ok());
    assert!(validate_buf_len(MAX_FFI_BUF_BYTES, "buf").is_ok());

    for bad in [MAX_FFI_BUF_BYTES + 1, usize::MAX] {
        let (code, msg) = validate_buf_len(bad, "buf").unwrap_err();
        assert_eq!(code, MORZE_ERR_INVALID_ARG);
        assert!(msg.contains("MAX_FFI_BUF_BYTES"));

        let dummy = [0u8; 1];
        assert_eq!(slice_arg(dummy.as_ptr(), bad, "data").unwrap_err().0, MORZE_ERR_INVALID_ARG);
        let mut out = [0u8; 1];
        assert_eq!(
            validate_mut_buf(out.as_mut_ptr(), bad, "dst").unwrap_err().0,
            MORZE_ERR_INVALID_ARG
        );
    }

    assert!(validate_gpu_len(0, "gpu_dev_ptr").is_ok());
    assert!(validate_gpu_len(MAX_FFI_BUF_BYTES + 1, "gpu_dev_ptr").is_ok());
    assert!(validate_gpu_len(32 * 1024 * 1024 * 1024, "gpu_dev_ptr").is_ok());
    let dummy = [0u8; 1];
    assert!(validate_gpu_ptr(dummy.as_ptr(), MAX_FFI_BUF_BYTES + 1, "gpu_dev_ptr").is_ok());
    assert!(validate_gpu_ptr(0x1000 as *const u8, 32 * 1024 * 1024 * 1024, "gpu_dev_ptr").is_ok());
    assert_eq!(
        validate_gpu_ptr((u64::MAX - 7) as *const u8, 16, "gpu_dev_ptr")
            .unwrap_err()
            .0,
        MORZE_ERR_INVALID_ARG
    );

    assert_eq!(slice_arg(ptr::null(), 0, "data").unwrap(), &[] as &[u8]);
    assert_eq!(
        slice_arg(ptr::null(), 4, "data").unwrap_err().0,
        MORZE_ERR_INVALID_ARG
    );
    assert!(validate_mut_buf(ptr::null_mut(), 0, "dst").is_ok());
    assert_eq!(
        validate_mut_buf(ptr::null_mut(), 4, "dst").unwrap_err().0,
        MORZE_ERR_INVALID_ARG
    );
    assert_eq!(
        validate_gpu_ptr(ptr::null::<u8>(), 4, "gpu_dev_ptr").unwrap_err().0,
        MORZE_ERR_INVALID_ARG
    );
}

#[test]
fn test_panic_catching_helpers() {
    let rc = run_i32(|| panic!("boom-i32"));
    assert_eq!(rc, MORZE_ERR_INTERNAL);
    assert!(last_error_str().contains("boom-i32"));

    let rc_ok = run_i32(|| Ok(()));
    assert_eq!(rc_ok, MORZE_OK);
    assert!(last_error_str().is_empty());

    let p: *mut u8 = run_ptr(|| panic!("boom-ptr"));
    assert!(p.is_null());
    assert!(last_error_str().contains("boom-ptr"));

    run_void(|| panic!("boom-void"));
    assert!(last_error_str().contains("boom-void"));

    let v = run_val(42u64, || panic!("boom-val"));
    assert_eq!(v, 42);
    assert!(last_error_str().contains("boom-val"));

    let rc_str = run_i32(|| panic!("{}", String::from("owned-panic")));
    assert_eq!(rc_str, MORZE_ERR_INTERNAL);
    assert!(last_error_str().contains("owned-panic"));
}

#[test]
fn test_bytes_roundtrip_and_free() {
    let data = b"hello morze ffi".to_vec();
    let buf = MorzeBytes::from_vec(data.clone());
    assert!(!buf.ptr.is_null());
    assert_eq!(buf.len, data.len());
    assert!(buf.cap >= data.len());
    let observed = unsafe { std::slice::from_raw_parts(buf.ptr, buf.len) };
    assert_eq!(observed, data.as_slice());
    morze_bytes_free(buf);

    let empty = MorzeBytes::from_vec(Vec::new());
    assert!(empty.ptr.is_null());
    assert_eq!(empty.len, 0);
    assert_eq!(empty.cap, 0);
    morze_bytes_free(empty);

    morze_bytes_free(MorzeBytes {
        ptr: ptr::null_mut(),
        len: 0,
        cap: 0,
    });

    // Reject len > cap without invoking Vec::from_raw_parts UB.
    let mut backing = vec![1u8, 2, 3, 4];
    morze_bytes_free(MorzeBytes {
        ptr: backing.as_mut_ptr(),
        len: 8,
        cap: 4,
    });
    assert_eq!(backing, vec![1, 2, 3, 4]);
}

#[test]
fn test_protection_and_config_parsing() {
    assert_eq!(
        protection_from_rep(3, 2).unwrap(),
        ProtectionSpec::Replicate { n: 3, w: 2 }
    );
    assert!(protection_from_rep(0, 1).is_err());
    assert!(protection_from_rep(2, 0).is_err());
    assert!(protection_from_rep(2, 3).is_err());

    assert!(ec_protection(4, 2, 4096).is_ok());
    assert!(ec_protection(0, 2, 4096).is_err());
    assert!(ec_protection(4, 0, 4096).is_err());
    assert!(ec_protection(4, 2, 0).is_err());

    assert!(ulrc_protection(4, 3, 1, 4096).is_ok());
    assert!(ulrc_protection(0, 2, 1, 4096).is_err());

    assert_eq!(parse_gpu_mode(MORZE_GPU_RDMA_STRICT).unwrap(), GpuRdmaMode::Strict);
    assert_eq!(
        parse_gpu_mode(MORZE_GPU_RDMA_ALLOW_HOST_STAGING).unwrap(),
        GpuRdmaMode::AllowHostStaging
    );
    assert!(parse_gpu_mode(7).is_err());

    let dev = CString::new("mlx5_0").unwrap();
    let cfg = parse_rdma_client_config(dev.as_ptr(), -1, 0).unwrap();
    assert_eq!(cfg.device, "mlx5_0");
    assert_eq!(cfg.gid_index, None);
    let cfg2 = parse_rdma_client_config(dev.as_ptr(), 3, 128 * 1024).unwrap();
    assert_eq!(cfg2.gid_index, Some(3));
    assert_eq!(cfg2.threshold_bytes, 128 * 1024);
    assert!(parse_rdma_client_config(dev.as_ptr(), 256, 0).is_err());
    assert!(parse_rdma_client_config(ptr::null::<c_char>(), 0, 0).is_err());
}

#[test]
fn test_append_opts_mapping() {
    let def = map_append_opts(MorzeAppendOpts {
        rep_n: 0,
        rep_w: 0,
        commit_mode: MORZE_COMMIT_DEFAULT,
        max_chunk_bytes: 0,
    })
    .unwrap();
    assert!(def.protection.is_none());
    assert!(def.commit_mode.is_none());
    assert!(def.max_chunk_bytes.is_none());

    let custom = map_append_opts(MorzeAppendOpts {
        rep_n: 3,
        rep_w: 2,
        commit_mode: MORZE_COMMIT_ON_SEAL_OR_ROLLOVER,
        max_chunk_bytes: 1024,
    })
    .unwrap();
    assert_eq!(
        custom.protection,
        Some(ProtectionSpec::Replicate { n: 3, w: 2 })
    );
    assert_eq!(custom.commit_mode, Some(AppendCommitMode::OnSealOrRollover));
    assert_eq!(custom.max_chunk_bytes, Some(1024));

    assert!(map_append_opts(MorzeAppendOpts {
        rep_n: 2,
        rep_w: 3,
        commit_mode: MORZE_COMMIT_PER_FLUSH,
        max_chunk_bytes: 0,
    })
    .is_err());
    assert!(map_append_opts(MorzeAppendOpts {
        rep_n: 3,
        rep_w: 2,
        commit_mode: 99,
        max_chunk_bytes: 0,
    })
    .is_err());
}

#[test]
fn test_chunk_id_and_peers_parsing() {
    let lo = 0x0123_4567_89ab_cdefu64;
    let hi = 0xfedc_ba98_7654_3210u64;
    let id = chunk_id_from_parts(lo, hi);
    assert_eq!(id as u64, lo);
    assert_eq!((id >> 64) as u64, hi);

    let anchor = parse_peers_csv("127.0.0.1:9001, , 127.0.0.1:9002").unwrap();
    assert_eq!(anchor.peers.len(), 2);
    assert_eq!(anchor.peers[0].id, 1);
    assert_eq!(anchor.peers[0].addr, "127.0.0.1:9001");
    assert_eq!(anchor.peers[1].id, 2);
    assert_eq!(anchor.peers[1].addr, "127.0.0.1:9002");

    let explicit = parse_peers_csv("3=127.0.0.1:9003, 127.0.0.1:9004").unwrap();
    assert_eq!(explicit.peers.len(), 2);
    assert_eq!(explicit.peers[0].id, 3);
    assert_eq!(explicit.peers[0].addr, "127.0.0.1:9003");
    assert_eq!(explicit.peers[1].id, 4);
    assert_eq!(explicit.peers[1].addr, "127.0.0.1:9004");

    assert!(parse_peers_csv("0=127.0.0.1:9001").is_err());
    assert!(parse_peers_csv("abc=127.0.0.1:9001").is_err());
    assert!(parse_peers_csv("1=").is_err());
    assert!(parse_peers_csv(" , ").is_err());
}

#[test]
fn test_error_mapping() {
    let nf = SnodeClientError::Rpc {
        code: CODE_NOT_FOUND,
        message: "missing chunk".to_string(),
    };
    assert_eq!(map_snode_err(&nf), MORZE_ERR_NOT_FOUND);

    let other = SnodeClientError::Rpc {
        code: 0x2,
        message: "other error".to_string(),
    };
    assert_eq!(map_snode_err(&other), MORZE_ERR_IO);

    assert_eq!(
        map_snode_err(&SnodeClientError::UnsupportedProtection("bad")),
        MORZE_ERR_INVALID_ARG
    );
    assert_eq!(
        map_fs_err(&FsClientError::Protocol("bad frame".to_string())),
        MORZE_ERR_INTERNAL
    );
    assert_eq!(
        map_fs_err(&FsClientError::Fs("file is sealed".to_string())),
        MORZE_ERR_SEALED
    );
    assert_eq!(
        map_gpu_err(&GpuRdmaError::InvalidArgument("null".to_string())),
        MORZE_ERR_INVALID_ARG
    );
    assert_eq!(
        map_gpu_err(&GpuRdmaError::UnsupportedDirectRdma("none".to_string())),
        MORZE_ERR_IO
    );
}

#[test]
fn test_gpu_ffi_null_and_error_handling() {
    unsafe {
        assert!(morze_gpu_fs_open(ptr::null(), ptr::null(), MORZE_GPU_RDMA_STRICT, 0).is_null());
        assert!(last_error_str().contains("anchor_json"));

        assert!(morze_gpu_snode_open(ptr::null(), ptr::null(), MORZE_GPU_RDMA_STRICT, 0).is_null());
        assert!(last_error_str().contains("anchor_json"));

        let bad_json = CString::new("{").unwrap();
        assert!(morze_gpu_fs_open(bad_json.as_ptr(), ptr::null(), MORZE_GPU_RDMA_STRICT, 0).is_null());
        assert!(last_error_str().contains("anchor_json"));
        assert!(
            morze_gpu_snode_open(bad_json.as_ptr(), ptr::null(), MORZE_GPU_RDMA_STRICT, 0).is_null()
        );
        assert!(last_error_str().contains("anchor_json"));

        let valid_json = CString::new(r#"{"cluster_uuid":0,"peers":[]}"#).unwrap();
        assert!(morze_gpu_fs_open(valid_json.as_ptr(), ptr::null(), 99, 0).is_null());
        assert!(last_error_str().contains("gpu_mode"));
        assert!(morze_gpu_snode_open(valid_json.as_ptr(), ptr::null(), 99, 0).is_null());
        assert!(last_error_str().contains("gpu_mode"));

        let mut evicted = usize::MAX;
        assert_eq!(
            morze_gpu_fs_evict_ptr(ptr::null_mut(), 0x1000, &mut evicted),
            MORZE_ERR_INVALID_ARG
        );
        assert!(last_error_str().contains("client"));
        assert_eq!(evicted, usize::MAX);

        assert_eq!(
            morze_gpu_snode_evict_ptr(ptr::null_mut(), 0x1000, &mut evicted),
            MORZE_ERR_INVALID_ARG
        );
        assert!(last_error_str().contains("client"));
        assert_eq!(evicted, usize::MAX);

        assert_eq!(
            morze_gpu_fs_read_into_ptr(
                ptr::null_mut(),
                ptr::null(),
                0,
                0,
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_gpu_fs_write_from_ptr(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                ptr::null_mut(),
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_gpu_fs_append_from_ptr(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                ptr::null_mut(),
                ptr::null_mut(),
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_gpu_snode_get_into_ptr(
                ptr::null_mut(),
                1,
                0,
                0,
                3,
                2,
                ptr::null_mut(),
                0,
                ptr::null_mut(),
                ptr::null_mut(),
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_gpu_snode_get_range_into_ptr(
                ptr::null_mut(),
                1,
                0,
                0,
                0,
                0,
                3,
                2,
                ptr::null_mut(),
                0,
                ptr::null_mut(),
                ptr::null_mut(),
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_gpu_snode_put_from_ptr(
                ptr::null_mut(),
                1,
                0,
                0,
                3,
                2,
                ptr::null(),
                0,
                ptr::null_mut(),
            ),
            MORZE_ERR_INVALID_ARG
        );
        assert_eq!(
            morze_gpu_snode_append_from_ptr(
                ptr::null_mut(),
                1,
                0,
                0,
                0,
                3,
                2,
                ptr::null(),
                0,
                ptr::null_mut(),
                ptr::null_mut(),
            ),
            MORZE_ERR_INVALID_ARG
        );
    }
}

#[test]
fn test_pool_handle_concurrent_close() {
    let anchor = Anchor {
        peers: vec![AnchorPeer {
            id: 1,
            addr: "127.0.0.1:1".to_string(),
            raft_secret: None,
        }],
        cluster_uuid: 0,
        auth_token: None,
        raft_token: None,
    };
    for _ in 0..32 {
        let handle = register_pool(MorzeFsPool {
            inner: FsClientPool::from_anchor(anchor.clone(), 1),
            closed: AtomicBool::new(false),
            in_flight: Mutex::new(0),
            zero_in_flight: Condvar::new(),
        }) as usize;
        let barrier = Arc::new(Barrier::new(5));
        let mut threads = Vec::new();
        for _ in 0..4 {
            let b = Arc::clone(&barrier);
            threads.push(thread::spawn(move || {
                b.wait();
                for _ in 0..64 {
                    let ptr = handle as *mut MorzeFsPool;
                    if let Ok(guard) = PoolGuard::acquire(ptr) {
                        thread::yield_now();
                        drop(guard);
                    }
                }
            }));
        }
        let b = Arc::clone(&barrier);
        let closer = thread::spawn(move || {
            b.wait();
            unsafe { morze_pool_close(handle as *mut MorzeFsPool) };
            unsafe { morze_pool_close(handle as *mut MorzeFsPool) };
        });
        for t in threads {
            t.join().unwrap();
        }
        closer.join().unwrap();
        assert!(PoolGuard::acquire(handle as *mut MorzeFsPool).is_err());
    }
}
