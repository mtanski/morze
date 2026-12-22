use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use diskio::{
    format_extent_store, fsck_extent_store, open_lanes, DeviceClass, Discarder, ExtentFormatConfig,
    UnitId, UnitManagerConfig, UnitManagerHandle,
};

struct FailingDiscarder {
    calls: Arc<AtomicUsize>,
}

impl Discarder for FailingDiscarder {
    fn discard_range(&mut self, _unit: UnitId, _offset: u64, _len: u64) -> io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Err(io::Error::from_raw_os_error(libc::EIO))
    }
}

#[test]
fn t3_discard_error_does_not_return_units_to_free_pool() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (mgr, mut caches) = UnitManagerHandle::spawn(
        UnitManagerConfig {
            lane_count: 1,
            unit_count: 4,
            alloc_unit_bytes: 8192,
            data_offset: 0,
            standby_target: 4,
            ring_capacity: 64,
        },
        Box::new(FailingDiscarder {
            calls: calls.clone(),
        }),
        &[],
    );

    let cache = &mut caches[0];
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut got = Vec::new();
    while got.len() < 4 && Instant::now() < deadline {
        cache.drain_grants();
        while let Some(u) = cache.try_alloc() {
            got.push(u);
        }
        if got.len() < 4 {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    assert_eq!(got.len(), 4);

    // Release all 4 units; discarder returns EIO so none may return to free pool.
    let _ = cache.release(got);
    let deadline = Instant::now() + Duration::from_secs(2);
    while calls.load(Ordering::Relaxed) < 4 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 4);

    cache.request_refill(4);
    std::thread::sleep(Duration::from_millis(50));
    cache.drain_grants();
    assert_eq!(cache.try_alloc(), None, "failed-discard unit was reused!");

    drop(mgr);
}

#[test]
fn t4_superblock_ab_fallback_and_fsck() {
    let dir = std::env::temp_dir().join(format!("diskio_torture_sb_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("store.img");

    format_extent_store(
        &path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(8),
            alloc_unit_bytes: 8192,
            unit_count: 32,
            shard_meta_len: 512 * 1024,
        },
    )
    .unwrap();

    // Corrupt SB A (offset 0); open and fsck must fall back to SB B (offset 4096).
    {
        use std::os::unix::fs::FileExt;
        let f = std::fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
        let bad = [0xFFu8; 64];
        f.write_all_at(&bad, 0).unwrap();
        f.sync_all().unwrap();
    }

    let report = fsck_extent_store(&path).unwrap();
    assert_eq!(report.superblock.shard_count, 8);
    let (mgr, stores) = open_lanes(&path, 2).unwrap();
    assert_eq!(stores.len(), 2);
    drop(stores);
    drop(mgr);

    // Corrupt SB B too; open and fsck must refuse.
    {
        use std::os::unix::fs::FileExt;
        let f = std::fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
        let bad = [0xFFu8; 64];
        f.write_all_at(&bad, 4096).unwrap();
        f.sync_all().unwrap();
    }
    assert!(fsck_extent_store(&path).is_err());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore]
fn t_zns_null_blk_reset_zone_roundtrip() {
    let dev = std::env::var("MORZE_ZNS_DEV")
        .expect("set MORZE_ZNS_DEV to an ephemeral zoned null_blk device (e.g. /dev/nullb0)");
    let path = std::path::Path::new(&dev);

    let unit_bytes = 4 * 1024 * 1024u64;
    let unit_count = 31u32;
    format_extent_store(
        path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Zns,
            shard_count: Some(4),
            alloc_unit_bytes: unit_bytes,
            unit_count,
            shard_meta_len: 512 * 1024,
        },
    )
    .expect("format ZNS null_blk");

    let (mgr, mut stores) = open_lanes(path, 1).expect("open ZNS null_blk");
    let store = &mut stores[0];
    let shard = store.shard_ids()[0];
    let payload = vec![0xA5u8; 4096];

    // Write and read chunks across 4 sequential zones, then delete them to trigger BLKRESETZONE.
    for i in 0..4u128 {
        let cid = i + 1;
        store.create(shard, cid).expect("create chunk");
        store.append(shard, cid, 0, &payload).expect("append chunk");
        store.seal(shard, cid).expect("seal chunk");
        let got = store
            .read_range(shard, cid, 0, payload.len())
            .expect("read chunk");
        assert_eq!(got, payload);
        store.delete(shard, cid).expect("delete chunk");
    }

    // Give background UnitManager time to issue BLKRESETZONE and refill standbys.
    std::thread::sleep(Duration::from_millis(200));

    // Re-allocate, write, and read again to confirm reset zones accept sequential writes.
    for i in 0..4u128 {
        let cid = i + 100;
        store.create(shard, cid).expect("re-create chunk");
        store
            .append(shard, cid, 0, &payload)
            .expect("re-append chunk");
        store.seal(shard, cid).expect("re-seal chunk");
        let got = store
            .read_range(shard, cid, 0, payload.len())
            .expect("re-read chunk");
        assert_eq!(got, payload);
    }

    drop(stores);
    drop(mgr);
    let report = fsck_extent_store(path).expect("fsck ZNS null_blk");
    assert_eq!(report.superblock.device_class, DeviceClass::Zns as u8);
}
