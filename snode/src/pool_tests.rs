use super::*;
use crate::pool_table::{
    PoolAppend, PoolChunkTable, PoolDelete, PoolGet, PoolGetRange, PoolGetRangeVersioned,
    PoolGetVersioned, PoolList, PoolPut, PoolPutVersioned, PoolSeal,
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
    put1.push(0);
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
    put2.push(0);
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
    overwrite.push(0);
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
        let mut v = Vec::with_capacity(21 + body.len());
        v.extend_from_slice(&pool_id.to_le_bytes());
        v.extend_from_slice(id);
        v.push(0);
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

#[test]
fn list_numeric_le_order_and_cursor_pagination() {
    let table = PoolChunkTable::new();
    let id1 = 1u128.to_le_bytes();
    let id256 = 256u128.to_le_bytes();
    table.put(1, id256, b"b").unwrap();
    table.put(1, id1, b"a").unwrap();

    let page1 = table.list(1, &0u128.to_le_bytes(), 1);
    assert_eq!(page1, vec![id1]);

    let page2 = table.list(1, &2u128.to_le_bytes(), 1);
    assert_eq!(page2, vec![id256]);
}

#[test]
fn pool_put_and_append_multi_segment_zero_copy() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    let fs = Arc::new(crate::MemFs::new());
    let table = Arc::new(PoolChunkTable::new());
    let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
    let mut put = PoolPut {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        seg_scratch: Vec::new(),
    };
    let mut append = PoolAppend {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        scratch: Vec::new(),
    };

    let id = [0x55u8; 16];
    let mut full_put = Vec::new();
    full_put.extend_from_slice(&3u32.to_le_bytes());
    full_put.extend_from_slice(&id);
    full_put.push(2);
    full_put.extend_from_slice(b"hello-world-segments");

    let put_segs = [
        bytes::Bytes::copy_from_slice(&full_put[..10]),
        bytes::Bytes::copy_from_slice(&full_put[10..26]),
        bytes::Bytes::copy_from_slice(&full_put[26..]),
    ];
    let req = Request {
        op: OP_POOL_PUT,
        flags: 0,
        tenant: 0,
        epoch: 1,
        deadline_ms: 0,
        request_id: 1,
        peer_key: 1,
        payload: &[],
        segments: Some(&put_segs),
    };
    match put.handle(&req) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok on multi-segment pool_put, got {other:?}"),
    }
    assert_eq!(table.get(3, &id).unwrap(), b"hello-world-segments");
    assert_eq!(table.encoding_id(3, &id), 2);

    let id2 = [0x66u8; 16];
    let mut full_app = Vec::new();
    full_app.extend_from_slice(&3u32.to_le_bytes());
    full_app.extend_from_slice(&id2);
    full_app.extend_from_slice(&0u64.to_le_bytes());
    full_app.extend_from_slice(b"part1-part2");
    let app_segs = [
        bytes::Bytes::copy_from_slice(&full_app[..14]),
        bytes::Bytes::copy_from_slice(&full_app[14..32]),
        bytes::Bytes::copy_from_slice(&full_app[32..]),
    ];
    let app_req = Request {
        op: OP_POOL_APPEND,
        flags: 0,
        tenant: 0,
        epoch: 1,
        deadline_ms: 0,
        request_id: 2,
        peer_key: 1,
        payload: &[],
        segments: Some(&app_segs),
    };
    match append.handle(&app_req) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 11);
        }
        other => panic!("expected Ok(11) on multi-segment pool_append, got {other:?}"),
    }
    assert_eq!(table.get(3, &id2).unwrap(), b"part1-part2");
    assert!(append.scratch.capacity() >= full_app.len());
}

fn decode_ver_reply(body: &[u8]) -> ((u64, u32), &[u8]) {
    let epoch = u64::from_le_bytes(body[..8].try_into().unwrap());
    let seq = u32::from_le_bytes(body[8..12].try_into().unwrap());
    ((epoch, seq), &body[12..])
}

#[test]
fn pool_versioned_opcodes_ram_and_multi_segment() {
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
    let mut put_ver = PoolPutVersioned {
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
    let mut get_ver = PoolGetVersioned {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        lane_count: 1,
    };
    let mut get_range_ver = PoolGetRangeVersioned {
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

    let pool_id = 4u32;
    let id = [0x33u8; 16];
    let raw_payload = b"MZVR-raw-user-bytes-not-a-header";

    let mut req_body = Vec::with_capacity(33 + raw_payload.len());
    req_body.extend_from_slice(&pool_id.to_le_bytes());
    req_body.extend_from_slice(&id);
    req_body.extend_from_slice(&9u64.to_le_bytes());
    req_body.extend_from_slice(&7u32.to_le_bytes());
    req_body.push(3);
    req_body.extend_from_slice(raw_payload);

    // Stale epoch rejected.
    match put_ver.handle(&make_req(OP_POOL_PUT_VER, 1, &req_body)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH, got {other:?}"),
    }

    // Multi-segment versioned PUT succeeds.
    let segs = [
        bytes::Bytes::copy_from_slice(&req_body[..12]),
        bytes::Bytes::copy_from_slice(&req_body[12..30]),
        bytes::Bytes::copy_from_slice(&req_body[30..]),
    ];
    let seg_req = Request {
        op: OP_POOL_PUT_VER,
        flags: 0,
        tenant: 0,
        epoch: 2,
        deadline_ms: 0,
        request_id: 2,
        peer_key: 1,
        payload: &[],
        segments: Some(&segs),
    };
    match put_ver.handle(&seg_req) {
        HandlerOutcome::Reply(Reply::Ok { .. }) => {}
        other => panic!("expected Ok on multi-segment pool_put_ver, got {other:?}"),
    }

    // Unversioned GET returns raw unprefixed payload starting with b"MZVR...".
    let mut key = Vec::with_capacity(20);
    key.extend_from_slice(&pool_id.to_le_bytes());
    key.extend_from_slice(&id);
    match get.handle(&make_req(OP_POOL_GET, 0, &key)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), raw_payload),
        other => panic!("expected raw bytes on pool_get, got {other:?}"),
    }

    // Versioned GET returns 12-byte version header + exact raw payload.
    match get_ver.handle(&make_req(OP_POOL_GET_VER, 0, &key)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(decode_ver_reply(&body), ((9, 7), &raw_payload[..]));
        }
        other => panic!("expected versioned reply, got {other:?}"),
    }

    // Versioned GET_RANGE uses exact logical user byte offset.
    let mut range_req = Vec::with_capacity(32);
    range_req.extend_from_slice(&key);
    range_req.extend_from_slice(&5u64.to_le_bytes());
    range_req.extend_from_slice(&8u32.to_le_bytes());
    match get_range_ver.handle(&make_req(OP_POOL_GET_RANGE_VER, 0, &range_req)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(decode_ver_reply(&body), ((9, 7), &raw_payload[5..13]));
        }
        other => panic!("expected versioned range reply, got {other:?}"),
    }

    // Unversioned overwrite resets version to (0, 0).
    let mut overwrite = Vec::with_capacity(21 + 5);
    overwrite.extend_from_slice(&key);
    overwrite.push(0);
    overwrite.extend_from_slice(b"fresh");
    assert!(matches!(
        put.handle(&make_req(OP_POOL_PUT, 2, &overwrite)),
        HandlerOutcome::Reply(Reply::Ok { .. })
    ));
    match get_ver.handle(&make_req(OP_POOL_GET_VER, 0, &key)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(decode_ver_reply(&body), ((0, 0), &b"fresh"[..]));
        }
        other => panic!("expected reset version (0, 0), got {other:?}"),
    }

    // Delete clears entry and version.
    assert!(matches!(
        del.handle(&make_req(OP_POOL_DELETE, 2, &key)),
        HandlerOutcome::Reply(Reply::Ok { .. })
    ));
    match get_ver.handle(&make_req(OP_POOL_GET_VER, 0, &key)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND);
        }
        other => panic!("expected CODE_NOT_FOUND after delete, got {other:?}"),
    }
}

#[test]
fn pool_versioned_opcodes_extent_fs_durable_reopen() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("extent_pool_ver.img");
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
    let pool_id = 11u32;
    let id = [0x77u8; 16];
    let raw_payload = b"MZVR-durable-user-bytes-0123456789";
    let mut key = Vec::with_capacity(20);
    key.extend_from_slice(&pool_id.to_le_bytes());
    key.extend_from_slice(&id);

    {
        let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open extent store");
        let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
        let mut put_ver = PoolPutVersioned {
            fs: Arc::clone(&fs),
            table,
            fence,
            lane_count: 1,
            seg_scratch: Vec::new(),
        };
        let mut body = Vec::with_capacity(33 + raw_payload.len());
        body.extend_from_slice(&key);
        body.extend_from_slice(&42u64.to_le_bytes());
        body.extend_from_slice(&3u32.to_le_bytes());
        body.push(1);
        body.extend_from_slice(raw_payload);
        assert!(matches!(
            put_ver.handle(&make_req(OP_POOL_PUT_VER, 1, &body)),
            HandlerOutcome::Reply(Reply::Ok { .. })
        ));
        drop(put_ver);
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
        let mut get_ver = PoolGetVersioned {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            lane_count: 1,
        };
        let mut get_range_ver = PoolGetRangeVersioned {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            lane_count: 1,
        };
        let mut put = PoolPut {
            fs: Arc::clone(&fs),
            table,
            fence,
            lane_count: 1,
            seg_scratch: Vec::new(),
        };

        // Raw GET returns exact unprefixed bytes.
        match get.handle(&make_req(OP_POOL_GET, 0, &key)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), raw_payload),
            other => panic!("expected raw bytes after reopen, got {other:?}"),
        }
        // Versioned GET returns persisted (42, 3) + raw bytes.
        match get_ver.handle(&make_req(OP_POOL_GET_VER, 0, &key)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(decode_ver_reply(&body), ((42, 3), &raw_payload[..]));
            }
            other => panic!("expected versioned bytes after reopen, got {other:?}"),
        }
        // Versioned GET_RANGE uses exact logical user byte offset.
        let mut range_req = Vec::with_capacity(32);
        range_req.extend_from_slice(&key);
        range_req.extend_from_slice(&0u64.to_le_bytes());
        range_req.extend_from_slice(&4u32.to_le_bytes());
        match get_range_ver.handle(&make_req(OP_POOL_GET_RANGE_VER, 0, &range_req)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(decode_ver_reply(&body), ((42, 3), b"MZVR".as_slice()));
            }
            other => panic!("expected versioned range reply after reopen, got {other:?}"),
        }

        // Unversioned overwrite resets version to (0, 0).
        let mut overwrite = Vec::with_capacity(21 + 9);
        overwrite.extend_from_slice(&key);
        overwrite.push(0);
        overwrite.extend_from_slice(b"overwrite");
        assert!(matches!(
            put.handle(&make_req(OP_POOL_PUT, 1, &overwrite)),
            HandlerOutcome::Reply(Reply::Ok { .. })
        ));
        match get_ver.handle(&make_req(OP_POOL_GET_VER, 0, &key)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(decode_ver_reply(&body), ((0, 0), b"overwrite".as_slice()));
            }
            other => panic!("expected version reset to (0, 0), got {other:?}"),
        }

        drop(get);
        drop(get_ver);
        drop(get_range_ver);
        drop(put);
        drop(fs);
        mgr.shutdown();
    }
}

#[test]
fn chunk_pg_matches_cnode_placement_formula() {
    for pg_count in [1u64, 4, 64, 1024, 65536] {
        for seed in 0u128..128 {
            let cid = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c834)
                ^ (seed << 65);
            let want = morze_cnode_proto::placement::chunk_pg(cid, pg_count);
            assert_eq!(diskio::chunk_pg(cid, pg_count), want);
            assert_eq!(cluster_caps::chunk_pg(cid, pg_count), want);
        }
    }
}

#[test]
fn pool_list_pg_and_retag_ram_handlers_and_validation() {
    use crate::pool_pg_ops::{PoolListPg, PoolRetag};
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};

    let fs = Arc::new(MemFs::new());
    let table = Arc::new(PoolChunkTable::new());
    let fence = Arc::new(cluster_caps::LaneEpochFence::new(5));
    let mut put = PoolPut {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        seg_scratch: Vec::new(),
    };
    let mut list_pg = PoolListPg {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        lane_count: 1,
    };
    let mut retag = PoolRetag {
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
    let make_list_pg = |pool_id: u32, pg_id: u64, pg_count: u64, enc: u8, cursor: u128, limit: u32| {
        let mut v = Vec::with_capacity(41);
        v.extend_from_slice(&pool_id.to_le_bytes());
        v.extend_from_slice(&pg_id.to_le_bytes());
        v.extend_from_slice(&pg_count.to_le_bytes());
        v.push(enc);
        v.extend_from_slice(&cursor.to_le_bytes());
        v.extend_from_slice(&limit.to_le_bytes());
        v
    };
    let make_retag = |pool_id: u32, cid: u128, enc: u8| {
        let mut v = Vec::with_capacity(21);
        v.extend_from_slice(&pool_id.to_le_bytes());
        v.extend_from_slice(&cid.to_le_bytes());
        v.push(enc);
        v
    };

    // Malformed OP_POOL_LIST_PG requests return CODE_BAD_REQUEST.
    for bad in [
        vec![0u8; 40],
        make_list_pg(1, 0, 0, ENCODING_ID_ANY, 0, 10),
        make_list_pg(1, 0, 3, ENCODING_ID_ANY, 0, 10),
        make_list_pg(1, 4, 4, ENCODING_ID_ANY, 0, 10),
    ] {
        match list_pg.handle(&make_req(OP_POOL_LIST_PG, 0, &bad)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_BAD_REQUEST),
            other => panic!("expected CODE_BAD_REQUEST, got {other:?}"),
        }
    }

    // Insert chunks into pool 1 with mixed encoding IDs.
    let pg_count = 4u64;
    let target_pg = 1u64;
    let mut expected = Vec::new();
    for cid in [1u128, 2, 3, 4, 5, 6, 7, 8, 255, 256, 257, 512] {
        let enc = (cid % 3) as u8;
        let mut req = Vec::with_capacity(25);
        req.extend_from_slice(&1u32.to_le_bytes());
        req.extend_from_slice(&cid.to_le_bytes());
        req.push(enc);
        req.extend_from_slice(b"data");
        assert!(matches!(
            put.handle(&make_req(OP_POOL_PUT, 5, &req)),
            HandlerOutcome::Reply(Reply::Ok { .. })
        ));
        if cluster_caps::chunk_pg(cid, pg_count) == target_pg {
            expected.push((cid, enc));
        }
    }
    expected.sort_by_key(|&(c, _)| c);
    assert!(!expected.is_empty());

    // List all encodings in target_pg.
    let req = make_list_pg(1, target_pg, pg_count, ENCODING_ID_ANY, 0, 100);
    match list_pg.handle(&make_req(OP_POOL_LIST_PG, 0, &req)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            let count = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
            assert_eq!(count, expected.len());
            for (i, &(want_cid, want_enc)) in expected.iter().enumerate() {
                let off = 4 + i * 17;
                assert_eq!(
                    u128::from_le_bytes(body[off..off + 16].try_into().unwrap()),
                    want_cid
                );
                assert_eq!(body[off + 16], want_enc);
            }
        }
        other => panic!("expected Ok on pool_list_pg, got {other:?}"),
    }

    // Stale epoch rejected on retag; missing chunk returns CODE_NOT_FOUND.
    let (target_cid, old_enc) = expected[0];
    let new_enc = old_enc.wrapping_add(1) % 3;
    match retag.handle(&make_req(OP_POOL_RETAG, 4, &make_retag(1, target_cid, new_enc))) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH, got {other:?}"),
    }
    match retag.handle(&make_req(OP_POOL_RETAG, 5, &make_retag(1, 99999, new_enc))) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND);
        }
        other => panic!("expected CODE_NOT_FOUND, got {other:?}"),
    }
    assert!(matches!(
        retag.handle(&make_req(OP_POOL_RETAG, 5, &make_retag(1, target_cid, new_enc))),
        HandlerOutcome::Reply(Reply::Ok { .. })
    ));
    assert_eq!(table.encoding_id(1, &target_cid.to_le_bytes()), new_enc);
    assert_eq!(table.get(1, &target_cid.to_le_bytes()).unwrap(), b"data");

    // Reserved encoding_id 0xFF must be rejected with CODE_BAD_REQUEST on PUT, PUT_VER, and RETAG.
    match retag.handle(&make_req(
        OP_POOL_RETAG,
        5,
        &make_retag(1, target_cid, ENCODING_ID_ANY),
    )) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_BAD_REQUEST),
        other => panic!("expected CODE_BAD_REQUEST on retag 0xFF, got {other:?}"),
    }
    assert_eq!(table.encoding_id(1, &target_cid.to_le_bytes()), new_enc);

    let mut bad_put = Vec::with_capacity(25);
    bad_put.extend_from_slice(&1u32.to_le_bytes());
    bad_put.extend_from_slice(&target_cid.to_le_bytes());
    bad_put.push(ENCODING_ID_ANY);
    bad_put.extend_from_slice(b"nope");
    match put.handle(&make_req(OP_POOL_PUT, 5, &bad_put)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_BAD_REQUEST),
        other => panic!("expected CODE_BAD_REQUEST on flat put 0xFF, got {other:?}"),
    }
    let bad_put_segs = [
        bytes::Bytes::copy_from_slice(&bad_put[..12]),
        bytes::Bytes::copy_from_slice(&bad_put[12..]),
    ];
    let bad_put_seg_req = Request {
        op: OP_POOL_PUT,
        flags: 0,
        tenant: 0,
        epoch: 5,
        deadline_ms: 0,
        request_id: 2,
        peer_key: 1,
        payload: &[],
        segments: Some(&bad_put_segs),
    };
    match put.handle(&bad_put_seg_req) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_BAD_REQUEST),
        other => panic!("expected CODE_BAD_REQUEST on segmented put 0xFF, got {other:?}"),
    }

    let mut put_ver = PoolPutVersioned {
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
        seg_scratch: Vec::new(),
    };
    let mut bad_put_ver = Vec::with_capacity(37);
    bad_put_ver.extend_from_slice(&1u32.to_le_bytes());
    bad_put_ver.extend_from_slice(&target_cid.to_le_bytes());
    bad_put_ver.extend_from_slice(&9u64.to_le_bytes());
    bad_put_ver.extend_from_slice(&1u32.to_le_bytes());
    bad_put_ver.push(ENCODING_ID_ANY);
    bad_put_ver.extend_from_slice(b"nope");
    match put_ver.handle(&make_req(OP_POOL_PUT_VER, 5, &bad_put_ver)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_BAD_REQUEST),
        other => panic!("expected CODE_BAD_REQUEST on flat put_ver 0xFF, got {other:?}"),
    }
    let bad_put_ver_segs = [
        bytes::Bytes::copy_from_slice(&bad_put_ver[..16]),
        bytes::Bytes::copy_from_slice(&bad_put_ver[16..]),
    ];
    let bad_put_ver_seg_req = Request {
        op: OP_POOL_PUT_VER,
        flags: 0,
        tenant: 0,
        epoch: 5,
        deadline_ms: 0,
        request_id: 3,
        peer_key: 1,
        payload: &[],
        segments: Some(&bad_put_ver_segs),
    };
    match put_ver.handle(&bad_put_ver_seg_req) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_BAD_REQUEST),
        other => panic!("expected CODE_BAD_REQUEST on segmented put_ver 0xFF, got {other:?}"),
    }
    assert_eq!(table.encoding_id(1, &target_cid.to_le_bytes()), new_enc);
    assert_eq!(table.get(1, &target_cid.to_le_bytes()).unwrap(), b"data");
}

#[test]
fn pool_stat_metadata_only_and_epoch_fencing() {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
    fn make_req<'a>(op: u8, epoch: u64, payload: &'a [u8]) -> Request<'a> {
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
    let fs = Arc::new(crate::MemFs::new());
    let table = Arc::new(PoolChunkTable::new());
    let fence = Arc::new(cluster_caps::LaneEpochFence::new(5));
    let mut stat = crate::pool_pg_ops::PoolStat {
        fs,
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count: 1,
    };
    let cid = [0x42u8; 16];
    let mut payload = [0u8; 20];
    payload[0..4].copy_from_slice(&3u32.to_le_bytes());
    payload[4..20].copy_from_slice(&cid);

    // Stale epoch rejected.
    match stat.handle(&make_req(OP_POOL_STAT, 4, &payload)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
        }
        other => panic!("expected CODE_STALE_EPOCH, got {other:?}"),
    }
    // Missing chunk returns CODE_NOT_FOUND.
    match stat.handle(&make_req(OP_POOL_STAT, 5, &payload)) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => {
            assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND);
        }
        other => panic!("expected CODE_NOT_FOUND, got {other:?}"),
    }
    // Versioned put -> OP_POOL_STAT returns exact [ver_epoch:8][ver_seq:4][len:8].
    table
        .put_versioned(3, cid, (7, 11), 1, &vec![0xCD; 513])
        .unwrap();
    match stat.handle(&make_req(OP_POOL_STAT, 5, &payload)) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(body.len(), 20);
            let epoch = u64::from_le_bytes(body[0..8].try_into().unwrap());
            let seq = u32::from_le_bytes(body[8..12].try_into().unwrap());
            let len = u64::from_le_bytes(body[12..20].try_into().unwrap());
            assert_eq!((epoch, seq, len), (7, 11, 513));
        }
        other => panic!("expected Reply::Ok for OP_POOL_STAT, got {other:?}"),
    }
    // Bad payload length rejected.
    match stat.handle(&make_req(OP_POOL_STAT, 5, &payload[..19])) {
        HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_BAD_REQUEST),
        other => panic!("expected CODE_BAD_REQUEST, got {other:?}"),
    }
}
