use super::*;
use crate::pool_table::{
    PoolAppend, PoolChunkTable, PoolDelete, PoolGet, PoolGetRange, PoolList, PoolPut, PoolSeal,
};

#[test]
fn pool_scoped_handlers_and_epoch_fencing() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    let fs = Arc::new(MemFs::new());
    let table = Arc::new(PoolChunkTable::new());
    let fence = Arc::new(cluster_caps::LaneEpochFence::new(2));
    let mut put = PoolPut {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        seg_scratch: Vec::new(),
    };
    let mut get = PoolGet {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        lane_count: 1,
    };
    let mut list = PoolList {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        lane_count: 1,
    };
    let mut del = PoolDelete {
        fs,
        table,
        fence,
        lane_count: 1,
    };
    let make_req = |op, epoch, payload| Request {
        op,
        flags: 0,
        tenant: 0,
        epoch,
        deadline_ms: 0,
        request_id: 1,
        peer_key: 1,
        payload,
        segments: None,
    };
    let id = [0xAAu8; 16];

    // Stale epoch rejected on 0x15.
    let mut put1 = Vec::new();
    put1.extend_from_slice(&1u32.to_le_bytes());
    put1.extend_from_slice(&id);
    put1.extend_from_slice(b"pool-one");
    match put.handle(&make_req(OP_POOL_PUT, 1, &put1)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH, got {other:?}"),
    }

    // Write same chunk_id into pool 1 and pool 2.
    match put.handle(&make_req(OP_POOL_PUT, 2, &put1)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok for pool 1 put, got {other:?}"),
    }
    let mut put2 = Vec::new();
    put2.extend_from_slice(&2u32.to_le_bytes());
    put2.extend_from_slice(&id);
    put2.extend_from_slice(b"pool-two");
    match put.handle(&make_req(OP_POOL_PUT, 2, &put2)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok for pool 2 put, got {other:?}"),
    }

    // Pool isolation on GET.
    let mut key1 = Vec::new();
    key1.extend_from_slice(&1u32.to_le_bytes());
    key1.extend_from_slice(&id);
    match get.handle(&make_req(OP_POOL_GET, 0, &key1)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-one"),
        other => panic!("expected pool-one, got {other:?}"),
    }
    let mut key2 = Vec::new();
    key2.extend_from_slice(&2u32.to_le_bytes());
    key2.extend_from_slice(&id);
    match get.handle(&make_req(OP_POOL_GET, 0, &key2)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-two"),
        other => panic!("expected pool-two, got {other:?}"),
    }

    // LIST pool 1 returns only 1 chunk (and inclusive cursor matches exact id).
    let mut list1 = Vec::new();
    list1.extend_from_slice(&1u32.to_le_bytes());
    list1.extend_from_slice(&id);
    list1.extend_from_slice(&10u32.to_le_bytes());
    match list.handle(&make_req(OP_POOL_LIST, 0, &list1)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u32::from_le_bytes(body[..4].try_into().unwrap()), 1);
            assert_eq!(&body[4..20], &id);
        }
        other => panic!("expected inclusive list result, got {other:?}"),
    }

    // Stale epoch rejected on 0x18 (leaves pool 1 intact).
    match del.handle(&make_req(OP_POOL_DELETE, 1, &key1)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH on delete, got {other:?}"),
    }
    match get.handle(&make_req(OP_POOL_GET, 0, &key1)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-one"),
        other => panic!("expected pool-one after stale delete, got {other:?}"),
    }

    // DELETE pool 1 at current epoch leaves pool 2 intact.
    match del.handle(&make_req(OP_POOL_DELETE, 2, &key1)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok on delete, got {other:?}"),
    }
    match get.handle(&make_req(OP_POOL_GET, 0, &key2)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-two"),
        other => panic!("expected pool-two after pool-1 delete, got {other:?}"),
    }
}

#[test]
fn ram_pool_byte_cap_enforced() {
    let table = PoolChunkTable::with_limits(16, RAM_POOL_MAX_ENTRIES);
    let id1 = [1u8; 16];
    let id2 = [2u8; 16];
    assert!(table.put(1, id1, b"0123456789").is_ok());
    assert!(table.put(1, id2, b"abcdefg").is_err());
    assert!(table.put(1, id1, b"0123456789abcdef").is_ok());
    assert!(table.delete(1, &id1));
    assert!(table.put(1, id2, b"abcdefg").is_ok());
}

#[test]
fn ram_pool_entry_cap_enforced() {
    let table = PoolChunkTable::with_limits(1024, 2);
    let id1 = [1u8; 16];
    let id2 = [2u8; 16];
    let id3 = [3u8; 16];
    assert!(table.put(1, id1, b"").is_ok());
    assert!(table.put(1, id2, b"").is_ok());
    assert!(table.put(1, id3, b"").is_err());
    assert!(matches!(
        table.append(1, id3, 0, b""),
        Err(pool_table::PoolAppendErr::ResourceExhausted)
    ));
    assert!(table.put(1, id1, b"ok").is_ok());
    assert!(table.delete(1, &id2));
    assert!(table.put(1, id3, b"").is_ok());
}

#[test]
fn pool_append_and_seal_ram_handlers() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    let fs = Arc::new(MemFs::new());
    let table = Arc::new(PoolChunkTable::with_limits(20, RAM_POOL_MAX_ENTRIES));
    let fence = Arc::new(cluster_caps::LaneEpochFence::new(3));
    let mut put = PoolPut {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        seg_scratch: Vec::new(),
    };
    let mut get = PoolGet {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        lane_count: 1,
    };
    let mut del = PoolDelete {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
    };
    let mut append = PoolAppend {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        scratch: Vec::new(),
    };
    let mut seal = PoolSeal {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
    };
    fn make_req(op: u8, epoch: u64, payload: &[u8]) -> Request<'_> {
        Request {
            op,
            flags: 0,
            tenant: 0,
            epoch,
            deadline_ms: 0,
            request_id: 1,
            peer_key: 1,
            payload,
            segments: None,
        }
    }
    let append_body = |pool: u32, id: &[u8; 16], off: u64, data: &[u8]| {
        let mut v = Vec::with_capacity(28 + data.len());
        v.extend_from_slice(&pool.to_le_bytes());
        v.extend_from_slice(id);
        v.extend_from_slice(&off.to_le_bytes());
        v.extend_from_slice(data);
        v
    };
    let key_body = |pool: u32, id: &[u8; 16]| {
        let mut v = Vec::with_capacity(20);
        v.extend_from_slice(&pool.to_le_bytes());
        v.extend_from_slice(id);
        v
    };

    let id = [0x11u8; 16];
    let missing = [0x22u8; 16];

    let req_stale = append_body(1, &id, 0, b"hello");
    match append.handle(&make_req(OP_POOL_APPEND, 2, &req_stale)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH on append, got {other:?}"),
    }
    let seal_req = key_body(1, &id);
    match seal.handle(&make_req(OP_POOL_SEAL, 2, &seal_req)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH on seal, got {other:?}"),
    }

    let miss_off = append_body(1, &missing, 5, b"x");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &miss_off)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND);
        }
        other => panic!("expected CODE_NOT_FOUND on missing non-zero append, got {other:?}"),
    }
    let miss_seal = key_body(1, &missing);
    match seal.handle(&make_req(OP_POOL_SEAL, 3, &miss_seal)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND);
        }
        other => panic!("expected CODE_NOT_FOUND on missing seal, got {other:?}"),
    }

    let a1 = append_body(1, &id, 0, b"hello ");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &a1)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 6);
        }
        other => panic!("expected Ok(6), got {other:?}"),
    }
    let a2 = append_body(1, &id, 6, b"world!");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &a2)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 12);
        }
        other => panic!("expected Ok(12), got {other:?}"),
    }

    for bad_off in [0u64, 5, 13] {
        let bad = append_body(1, &id, bad_off, b"x");
        match append.handle(&make_req(OP_POOL_APPEND, 3, &bad)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, CODE_OFFSET_MISMATCH);
            }
            other => panic!("expected CODE_OFFSET_MISMATCH for off={bad_off}, got {other:?}"),
        }
    }

    let over = append_body(1, &id, 12, b"123456789");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &over)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, CODE_RESOURCE_EXHAUSTED);
        }
        other => panic!("expected CODE_RESOURCE_EXHAUSTED, got {other:?}"),
    }
    match get.handle(&make_req(OP_POOL_GET, 0, &seal_req)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"hello world!"),
        other => panic!("expected unchanged bytes after cap error, got {other:?}"),
    }

    for _ in 0..2 {
        match seal.handle(&make_req(OP_POOL_SEAL, 3, &seal_req)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 12);
            }
            other => panic!("expected Ok(12) on seal, got {other:?}"),
        }
    }

    let post_seal = append_body(1, &id, 12, b"!");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &post_seal)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_SEALED),
        other => panic!("expected CODE_SEALED, got {other:?}"),
    }

    let mut overwrite = key_body(1, &id);
    overwrite.extend_from_slice(b"new");
    match put.handle(&make_req(OP_POOL_PUT, 3, &overwrite)) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok on overwrite put, got {other:?}"),
    }
    let after_put = append_body(1, &id, 3, b"!");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &after_put)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 4);
        }
        other => panic!("expected Ok(4) after overwrite put, got {other:?}"),
    }

    assert!(matches!(
        seal.handle(&make_req(OP_POOL_SEAL, 3, &seal_req)),
        HandlerOutcome::Reply(Reply::Ok { .. })
    ));
    assert!(matches!(
        del.handle(&make_req(OP_POOL_DELETE, 3, &seal_req)),
        HandlerOutcome::Reply(Reply::Ok { .. })
    ));
    let recreate = append_body(1, &id, 0, b"again");
    match append.handle(&make_req(OP_POOL_APPEND, 3, &recreate)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 5);
        }
        other => panic!("expected Ok(5) after delete + recreate, got {other:?}"),
    }
}

#[test]
fn pool_append_and_seal_extent_fs_durable_reopen() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("extent_pool_append.img");
    let cfg = diskio::ExtentFormatConfig {
        device_class: diskio::DeviceClass::Nvme,
        shard_count: Some(1),
        alloc_unit_bytes: 8192,
        unit_count: 8,
        shard_meta_len: 1024 * 1024,
    };
    diskio::format_extent_store(&path, &cfg).expect("format extent store");

    fn make_req(op: u8, epoch: u64, payload: &[u8]) -> Request<'_> {
        Request {
            op,
            flags: 0,
            tenant: 0,
            epoch,
            deadline_ms: 0,
            request_id: 1,
            peer_key: 1,
            payload,
            segments: None,
        }
    }
    let append_body = |pool: u32, id: &[u8; 16], off: u64, data: &[u8]| {
        let mut v = Vec::with_capacity(28 + data.len());
        v.extend_from_slice(&pool.to_le_bytes());
        v.extend_from_slice(id);
        v.extend_from_slice(&off.to_le_bytes());
        v.extend_from_slice(data);
        v
    };
    let key_body = |pool: u32, id: &[u8; 16]| {
        let mut v = Vec::with_capacity(20);
        v.extend_from_slice(&pool.to_le_bytes());
        v.extend_from_slice(id);
        v
    };

    let pool_id = 7u32;
    let id = [0x5Au8; 16];
    let b1 = vec![0x11u8; 3000];
    let b2 = vec![0x22u8; 4000];
    let b3 = vec![0x33u8; 3000];
    let mut expected = Vec::with_capacity(10_000);
    expected.extend_from_slice(&b1);
    expected.extend_from_slice(&b2);
    expected.extend_from_slice(&b3);

    {
        let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open extent store");
        let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
        let mut append = PoolAppend {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
            scratch: Vec::new(),
        };
        let mut seal = PoolSeal {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
        };

        let r1 = append_body(pool_id, &id, 0, &b1);
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r1)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 3000);
            }
            other => panic!("expected Ok(3000), got {other:?}"),
        }
        let r_bad = append_body(pool_id, &id, 2999, &b2);
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r_bad)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, CODE_OFFSET_MISMATCH);
            }
            other => panic!("expected CODE_OFFSET_MISMATCH, got {other:?}"),
        }
        let r2 = append_body(pool_id, &id, 3000, &b2);
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r2)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 7000);
            }
            other => panic!("expected Ok(7000), got {other:?}"),
        }
        let r3 = append_body(pool_id, &id, 7000, &b3);
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r3)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 10_000);
            }
            other => panic!("expected Ok(10000), got {other:?}"),
        }
        let seal_req = key_body(pool_id, &id);
        for _ in 0..2 {
            match seal.handle(&make_req(OP_POOL_SEAL, 1, &seal_req)) {
                HandlerOutcome::Reply(Reply::Ok { body }) => {
                    assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 10_000);
                }
                other => panic!("expected Ok(10000) on seal, got {other:?}"),
            }
        }
        let r_post = append_body(pool_id, &id, 10_000, b"nope");
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r_post)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_SEALED),
            other => panic!("expected CODE_SEALED, got {other:?}"),
        }
        drop(append);
        drop(seal);
        drop(fs);
        mgr.shutdown();
    }

    {
        let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("reopen extent store");
        let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
        let mut get = PoolGet {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            lane_count: 1,
        };
        let mut append = PoolAppend {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
            scratch: Vec::new(),
        };
        let key = key_body(pool_id, &id);
        match get.handle(&make_req(OP_POOL_GET, 0, &key)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &expected[..]),
            other => panic!("expected durable appended bytes after reopen, got {other:?}"),
        }
        let r_post = append_body(pool_id, &id, 10_000, b"nope");
        match append.handle(&make_req(OP_POOL_APPEND, 1, &r_post)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_SEALED),
            other => panic!("expected CODE_SEALED after reopen, got {other:?}"),
        }
        drop(get);
        drop(append);
        drop(fs);
        mgr.shutdown();
    }
}

#[test]
fn pool_get_range_ram_and_durable() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};

    fn range_body(pool_id: u32, id: &[u8; 16], offset: u64, len: u32) -> Vec<u8> {
        let mut v = Vec::with_capacity(32);
        v.extend_from_slice(&pool_id.to_le_bytes());
        v.extend_from_slice(id);
        v.extend_from_slice(&offset.to_le_bytes());
        v.extend_from_slice(&len.to_le_bytes());
        v
    }

    fn put_body(pool_id: u32, id: &[u8; 16], body: &[u8]) -> Vec<u8> {
        let mut v = Vec::with_capacity(20 + body.len());
        v.extend_from_slice(&pool_id.to_le_bytes());
        v.extend_from_slice(id);
        v.extend_from_slice(body);
        v
    }

    fn make_req(op: u8, epoch: u64, payload: &[u8]) -> Request<'_> {
        Request {
            op,
            flags: 0,
            tenant: 0,
            epoch,
            request_id: 0,
            peer_key: 0,
            deadline_ms: 0,
            payload,
            segments: None,
        }
    }

    fn assert_range_cases<B: FsBackend + ?Sized>(
        put: &mut PoolPut<B>,
        get_range: &mut PoolGetRange<B>,
    ) {
        let pool_id = 7u32;
        let id = [0x42u8; 16];
        let missing_id = [0x99u8; 16];
        let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();

        match put.handle(&make_req(OP_POOL_PUT, 1, &put_body(pool_id, &id, &data))) {
            HandlerOutcome::Reply(Reply::Ok { .. }) => {}
            other => panic!("expected Ok on pool_put, got {other:?}"),
        }

        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 0, 128))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[0..128]),
            other => panic!("expected head range, got {other:?}"),
        }
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 4000, 512))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[4000..4512]),
            other => panic!("expected middle range, got {other:?}"),
        }
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 9900, 100))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[9900..10000]),
            other => panic!("expected tail range, got {other:?}"),
        }
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 9950, 500))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[9950..10000]),
            other => panic!("expected clamped range, got {other:?}"),
        }
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 10_000, 64))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert!(body.is_empty()),
            other => panic!("expected empty at EOF, got {other:?}"),
        }
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 20_000, 64))) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert!(body.is_empty()),
            other => panic!("expected empty past EOF, got {other:?}"),
        }
        match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &missing_id, 0, 16))) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND)
            }
            other => panic!("expected CODE_NOT_FOUND, got {other:?}"),
        }
    }

    {
        let fs = Arc::new(MemFs::new());
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
        let mut put = PoolPut {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence,
            lane_count: 1,
            seg_scratch: Vec::new(),
        };
        let mut get_range = PoolGetRange {
            fs,
            table,
            lane_count: 1,
        };
        assert_range_cases(&mut put, &mut get_range);
    }

    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snode-pool-get-range.img");
        let cfg = diskio::ExtentFormatConfig {
            device_class: diskio::DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 8192,
            unit_count: 8,
            shard_meta_len: 1024 * 1024,
        };
        diskio::format_extent_store(&path, &cfg).expect("format extent store");

        let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open extent store");
        let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
        let mut put = PoolPut {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence,
            lane_count: 1,
            seg_scratch: Vec::new(),
        };
        let mut get_range = PoolGetRange {
            fs,
            table,
            lane_count: 1,
        };
        assert_range_cases(&mut put, &mut get_range);
        drop(put);
        drop(get_range);
        mgr.shutdown();
    }
}
