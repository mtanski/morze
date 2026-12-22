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
