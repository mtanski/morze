//! Integration tests for uneven fill, standby hoarding, true `ENOSPC`,
//! cross-lane zone reclamation, mixed-size fragmentation, and cross-`K` reopen.
//!
//! All tests use ephemeral files under `std::env::temp_dir()` (never raw block devices).

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use diskio::{
    format_extent_store, fsck_extent_store, open_lanes, ChunkId, DeviceClass, ExtentFormatConfig,
    ExtentSubmit, LaneExtentStore,
};

struct TempStoreDir {
    dir: PathBuf,
    path: PathBuf,
}

impl TempStoreDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "diskio_uneven_{tag}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.img");
        Self { dir, path }
    }
}

impl Drop for TempStoreDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn deterministic_payload(cid: ChunkId, len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    let seed = (cid as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5_5A5A_1234_5678;
    for (i, b) in out.iter_mut().enumerate() {
        let x = seed.wrapping_add((i as u64).wrapping_mul(0x517c_c1b7_2722_0a95));
        *b = ((x >> 16) ^ x) as u8;
    }
    out
}

fn is_enospc(err: &io::Error) -> bool {
    err.raw_os_error() == Some(libc::ENOSPC)
}

/// Submit a whole chunk write using the v2 extent allocator (`submit_put_gather_in_pool`)
/// and wait for completion via `quiesce()`.
fn put_chunk_sync(
    store: &mut LaneExtentStore,
    shard: u16,
    cid: ChunkId,
    data: &[u8],
) -> io::Result<()> {
    let res = store.submit_put_gather_in_pool(shard, 0, cid, &[bytes::Bytes::copy_from_slice(data)])?;
    if let ExtentSubmit::Done(r) = res {
        r?;
    }
    let completions = store.quiesce()?;
    for c in completions {
        if let diskio::ExtentCompletion::Write { result, .. } = c {
            result?;
        }
    }
    Ok(())
}

/// Poll `UnitManager` grants briefly until the store has a standby unit or
/// `timeout` expires.
fn wait_for_standby(store: &mut LaneExtentStore, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        store.drain_standby();
        if store.standby_len() > 0 {
            return true;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    store.drain_standby();
    store.standby_len() > 0
}

#[test]
fn skewed_single_shard_pulls_from_global_pool() {
    // 4 lanes, 16 shards, 32 zones of 256 KiB = 8 MiB total data region.
    let tmp = TempStoreDir::new("skewed");
    let zone_bytes = 256 * 1024u64;
    let unit_count = 32u32;
    format_extent_store(
        &tmp.path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(16),
            alloc_unit_bytes: zone_bytes,
            unit_count,
            shard_meta_len: 512 * 1024,
        },
    )
    .unwrap();

    let (mgr, mut stores) = open_lanes(&tmp.path, 4).unwrap();
    assert_eq!(stores.len(), 4);

    // Pour 95%+ of writes into shard 0 (Lane 0) while Lanes 1..3 remain idle.
    // We intentionally write 24 full zones (75% of the entire disk) to shard 0,
    // which is 3x larger than an equal 1/4 lane share (8 zones).
    let shard0 = 0u16;
    let mut written: BTreeMap<(u16, ChunkId), Vec<u8>> = BTreeMap::new();
    let chunk_size = zone_bytes as usize; // 256 KiB -> uses FreeExtent / full zone

    for i in 0..24u128 {
        let cid = i + 1;
        let payload = deterministic_payload(cid, chunk_size);
        let mut ok = false;
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            stores[0].drain_standby();
            match put_chunk_sync(&mut stores[0], shard0, cid, &payload) {
                Ok(()) => {
                    ok = true;
                    break;
                }
                Err(e) if is_enospc(&e) => {
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(e) => panic!("unexpected error writing skewed chunk {cid}: {e}"),
            }
        }
        assert!(
            ok,
            "shard 0 hit premature ENOSPC at zone {i}/24 (of {unit_count} total) while lanes 1..3 are idle"
        );
        written.insert((shard0, cid), payload);
    }

    // Drop a tiny 5% sprinkle on shard 1 (Lane 1) to verify other lanes still work.
    let cid_other = 1000u128;
    let p_other = deterministic_payload(cid_other, 64 * 1024);
    put_chunk_sync(&mut stores[1], 1, cid_other, &p_other).expect("lane 1 small write");
    written.insert((1, cid_other), p_other);

    // Verify all written chunks read back byte-exact.
    for (&(shard, cid), expected) in &written {
        let lane = (shard as usize) % 4;
        let got = stores[lane]
            .read_range_in_pool(shard, 0, cid, 0, expected.len())
            .expect("read skewed chunk");
        assert_eq!(&got, expected, "mismatch for shard={shard} cid={cid}");
    }

    drop(stores);
    mgr.shutdown();

    let report = fsck_extent_store(&tmp.path).expect("fsck skewed");
    assert_eq!(report.chunk_count, written.len() as u64);
    assert!(report.used_units >= 25);
}

#[test]
fn true_enospc_keeps_reads_and_deletes_unblocked() {
    let tmp = TempStoreDir::new("enospc");
    let zone_bytes = 256 * 1024u64;
    let unit_count = 8u32;
    format_extent_store(
        &tmp.path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(16),
            alloc_unit_bytes: zone_bytes,
            unit_count,
            shard_meta_len: 512 * 1024,
        },
    )
    .unwrap();

    let (mgr, mut stores) = open_lanes(&tmp.path, 4).unwrap();
    let mut live: BTreeMap<(u16, ChunkId), Vec<u8>> = BTreeMap::new();
    let chunk_size = zone_bytes as usize;

    // Fill every single zone until ENOSPC.
    let mut hit_enospc = false;
    for cid in 1u128..=(unit_count as u128 + 4) {
        let payload = deterministic_payload(cid, chunk_size);
        // Drain standby before trying so UnitManager has a chance to grant any free zone.
        let _ = wait_for_standby(&mut stores[0], Duration::from_millis(20));
        match put_chunk_sync(&mut stores[0], 0, cid, &payload) {
            Ok(()) => {
                live.insert((0, cid), payload);
            }
            Err(e) if is_enospc(&e) => {
                hit_enospc = true;
                break;
            }
            Err(e) => panic!("unexpected error while filling store: {e}"),
        }
    }
    assert!(hit_enospc, "expected ENOSPC when all zones are consumed");
    assert!(!live.is_empty(), "should have written chunks before ENOSPC");

    // Repeated PUTs at full capacity must return ENOSPC cleanly (no panic).
    let extra = deterministic_payload(9999, chunk_size);
    let err = put_chunk_sync(&mut stores[0], 0, 9999, &extra).unwrap_err();
    assert!(is_enospc(&err), "expected ENOSPC, got: {err}");

    // Also a small packed write must return ENOSPC cleanly.
    let small = deterministic_payload(10000, 4096);
    let err = put_chunk_sync(&mut stores[0], 0, 10000, &small).unwrap_err();
    assert!(is_enospc(&err), "expected ENOSPC for small PUT, got: {err}");

    // Reads must STILL succeed byte-exact while at 100% ENOSPC.
    for (&(shard, cid), expected) in &live {
        let got = stores[0]
            .read_range_in_pool(shard, 0, cid, 0, expected.len())
            .expect("GET must succeed at ENOSPC");
        assert_eq!(&got, expected);
    }

    // Deletes must STILL succeed while at 100% ENOSPC.
    let first_key = *live.keys().next().unwrap();
    stores[0]
        .delete_in_pool(first_key.0, 0, first_key.1)
        .expect("DELETE must succeed at ENOSPC");
    stores[0].quiesce().unwrap();
    live.remove(&first_key);

    // Remaining chunks must still read back cleanly.
    for (&(shard, cid), expected) in &live {
        let got = stores[0]
            .read_range_in_pool(shard, 0, cid, 0, expected.len())
            .expect("GET surviving chunk after DELETE");
        assert_eq!(&got, expected);
    }

    drop(stores);
    mgr.shutdown();

    let report = fsck_extent_store(&tmp.path).expect("fsck after ENOSPC + delete");
    assert_eq!(report.chunk_count, live.len() as u64);
}

#[test]
fn cross_lane_zone_reclamation() {
    let tmp = TempStoreDir::new("reclaim");
    let zone_bytes = 256 * 1024u64;
    let unit_count = 8u32;
    format_extent_store(
        &tmp.path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(16),
            alloc_unit_bytes: zone_bytes,
            unit_count,
            shard_meta_len: 512 * 1024,
        },
    )
    .unwrap();

    let (mgr, mut stores) = open_lanes(&tmp.path, 4).unwrap();
    let chunk_size = zone_bytes as usize;

    // Fill 4 zones on Lane 0 (shard 0) and drain any remaining zones on Lane 3 (shard 3).
    let mut lane0_cids = Vec::new();
    for i in 0..4u128 {
        let cid = i + 1;
        let payload = deterministic_payload(cid, chunk_size);
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut ok = false;
        while Instant::now() < deadline {
            stores[0].drain_standby();
            match put_chunk_sync(&mut stores[0], 0, cid, &payload) {
                Ok(()) => {
                    ok = true;
                    break;
                }
                Err(e) if is_enospc(&e) => std::thread::sleep(Duration::from_millis(2)),
                Err(e) => panic!("lane 0 write failed: {e}"),
            }
        }
        assert!(ok, "lane 0 should allocate zone {i}");
        lane0_cids.push(cid);
    }

    // Drain any idle standby units from lanes 1 and 2 so we test true full-disk
    // reclamation from Lane 0 -> Lane 3.
    let mut filler_cids: BTreeMap<(usize, u16, ChunkId), Vec<u8>> = BTreeMap::new();
    let mut next_cid = 100u128;
    for lane in [3usize, 1, 2, 0] {
        let shard = lane as u16;
        loop {
            stores[lane].drain_standby();
            let cid = next_cid;
            next_cid += 1;
            let payload = deterministic_payload(cid, chunk_size);
            match put_chunk_sync(&mut stores[lane], shard, cid, &payload) {
                Ok(()) => {
                    filler_cids.insert((lane, shard, cid), payload);
                }
                Err(e) if is_enospc(&e) => {
                    if !wait_for_standby(&mut stores[lane], Duration::from_millis(15)) {
                        break;
                    }
                }
                Err(e) => panic!("unexpected error filling lane {lane}: {e}"),
            }
        }
    }

    // Confirm Lane 3 is now at ENOSPC.
    let probe = deterministic_payload(9000, chunk_size);
    let err = put_chunk_sync(&mut stores[3], 3, 9000, &probe).unwrap_err();
    assert!(is_enospc(&err), "lane 3 must be at ENOSPC before reclamation");

    // Delete 2 chunks on Lane 0 -> UnitManager discards and grants freed zones to Lane 3.
    let deleted_cids = &lane0_cids[..2];
    for &cid in deleted_cids {
        stores[0].delete_in_pool(0, 0, cid).expect("delete on lane 0");
    }
    stores[0].quiesce().unwrap();

    // Lane 3 writes must immediately resume once UnitManager discards the freed zones.
    for j in 0..2u128 {
        let cid = 500 + j;
        let payload = deterministic_payload(cid, chunk_size);
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut resumed = false;
        while Instant::now() < deadline {
            stores[3].drain_standby();
            match put_chunk_sync(&mut stores[3], 3, cid, &payload) {
                Ok(()) => {
                    resumed = true;
                    filler_cids.insert((3, 3, cid), payload);
                    break;
                }
                Err(e) if is_enospc(&e) => std::thread::sleep(Duration::from_millis(2)),
                Err(e) => panic!("lane 3 resume write failed: {e}"),
            }
        }
        assert!(
            resumed,
            "lane 3 should resume writing after lane 0 deleted chunks (freed zone #{j})"
        );
    }

    // Verify surviving data across lanes.
    for (&(lane, shard, cid), expected) in &filler_cids {
        let got = stores[lane]
            .read_range_in_pool(shard, 0, cid, 0, expected.len())
            .expect("read surviving chunk");
        assert_eq!(&got, expected);
    }

    drop(stores);
    mgr.shutdown();

    let report = fsck_extent_store(&tmp.path).expect("fsck after cross-lane reclaim");
    assert_eq!(report.chunk_count, (2 + filler_cids.len()) as u64);
}

#[test]
fn uneven_mixed_sizes_and_fragmented_allocs() {
    // 2 MiB zones, 12 zones = 24 MiB total.
    let tmp = TempStoreDir::new("mixed");
    let zone_bytes = 2 * 1024 * 1024u64;
    let unit_count = 12u32;
    format_extent_store(
        &tmp.path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(8),
            alloc_unit_bytes: zone_bytes,
            unit_count,
            shard_meta_len: 512 * 1024,
        },
    )
    .unwrap();

    let (mgr, mut stores) = open_lanes(&tmp.path, 2).unwrap();
    let mut live: BTreeMap<(u16, ChunkId), Vec<u8>> = BTreeMap::new();
    let mut next_cid = 1u128;

    // 1. Write mixed 4 KiB and 64 KiB packed chunks on shard 0.
    for i in 0..32 {
        let cid = next_cid;
        next_cid += 1;
        let sz = if i % 2 == 0 { 4096 } else { 64 * 1024 };
        let payload = deterministic_payload(cid, sz);
        put_chunk_sync(&mut stores[0], 0, cid, &payload).expect("write packed mixed chunk");
        live.insert((0, cid), payload);
    }

    // 2. Write 512 KiB chunks that share FreeExtent zones (4 per 2 MiB zone).
    let mut half_meg_cids = Vec::new();
    for _ in 0..24 {
        let cid = next_cid;
        next_cid += 1;
        let payload = deterministic_payload(cid, 512 * 1024);
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut ok = false;
        while Instant::now() < deadline {
            stores[0].drain_standby();
            match put_chunk_sync(&mut stores[0], 0, cid, &payload) {
                Ok(()) => {
                    ok = true;
                    break;
                }
                Err(e) if is_enospc(&e) => std::thread::sleep(Duration::from_millis(2)),
                Err(e) => panic!("write 512 KiB chunk failed: {e}"),
            }
        }
        assert!(ok, "512 KiB chunk {cid} should fit");
        live.insert((0, cid), payload);
        half_meg_cids.push(cid);
    }

    // 3. Delete every other 512 KiB chunk to create alternating 512 KiB holes.
    for (idx, &cid) in half_meg_cids.iter().enumerate() {
        if idx % 2 == 0 {
            stores[0].delete_in_pool(0, 0, cid).unwrap();
            live.remove(&(0, cid));
        }
    }
    stores[0].quiesce().unwrap();

    // 4. Delete half of the packed chunks too.
    let packed_to_del: Vec<ChunkId> = live
        .keys()
        .filter(|&&(s, c)| s == 0 && c <= 32 && c % 2 == 0)
        .map(|&(_, c)| c)
        .collect();
    for cid in packed_to_del {
        stores[0].delete_in_pool(0, 0, cid).unwrap();
        live.remove(&(0, cid));
    }
    stores[0].quiesce().unwrap();

    // 5. Allocate multi-MiB chunks (3 MiB each) that must fragment across holes & zones.
    for _ in 0..3 {
        let cid = next_cid;
        next_cid += 1;
        let payload = deterministic_payload(cid, 3 * 1024 * 1024);
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut ok = false;
        while Instant::now() < deadline {
            stores[0].drain_standby();
            match put_chunk_sync(&mut stores[0], 0, cid, &payload) {
                Ok(()) => {
                    ok = true;
                    break;
                }
                Err(e) if is_enospc(&e) => std::thread::sleep(Duration::from_millis(2)),
                Err(e) => panic!("write 3 MiB fragmented chunk failed: {e}"),
            }
        }
        assert!(ok, "3 MiB fragmented chunk {cid} should allocate across holes");
        live.insert((0, cid), payload);
    }

    // Verify every single surviving and newly allocated chunk byte-exact.
    for (&(shard, cid), expected) in &live {
        let lane = (shard as usize) % 2;
        let got = stores[lane]
            .read_range_in_pool(shard, 0, cid, 0, expected.len())
            .expect("read mixed chunk");
        assert_eq!(&got, expected, "data mismatch for shard={shard} cid={cid}");
    }

    drop(stores);
    mgr.shutdown();

    let report = fsck_extent_store(&tmp.path).expect("fsck mixed fragmented");
    assert_eq!(report.chunk_count, live.len() as u64);
}

#[test]
fn cross_k_reopen_after_uneven_fill_and_enospc() {
    let tmp = TempStoreDir::new("cross_k");
    let zone_bytes = 256 * 1024u64;
    let unit_count = 16u32;
    format_extent_store(
        &tmp.path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(16),
            alloc_unit_bytes: zone_bytes,
            unit_count,
            shard_meta_len: 512 * 1024,
        },
    )
    .unwrap();

    let mut live: BTreeMap<(u16, ChunkId), Vec<u8>> = BTreeMap::new();
    let mut next_cid = 1u128;

    let verify_all = |stores: &[LaneExtentStore], live: &BTreeMap<(u16, ChunkId), Vec<u8>>| {
        let k = stores.len();
        for (&(shard, cid), expected) in live {
            let lane = (shard as usize) % k;
            let got = stores[lane]
                .read_range_in_pool(shard, 0, cid, 0, expected.len())
                .expect("read chunk across K reopen");
            assert_eq!(&got, expected, "mismatch at K={k} shard={shard} cid={cid}");
        }
    };

    // Phase 1: K=4, uneven fill into shard 0 + small sprinkle on shard 5, hit ENOSPC, delete, recover.
    {
        let (mgr, mut stores) = open_lanes(&tmp.path, 4).unwrap();
        // Uneven fill on shard 0 until ENOSPC.
        let mut hit_enospc = false;
        for _ in 0..(unit_count + 4) {
            let cid = next_cid;
            next_cid += 1;
            let payload = deterministic_payload(cid, zone_bytes as usize);
            let _ = wait_for_standby(&mut stores[0], Duration::from_millis(20));
            match put_chunk_sync(&mut stores[0], 0, cid, &payload) {
                Ok(()) => {
                    live.insert((0, cid), payload);
                }
                Err(e) if is_enospc(&e) => {
                    hit_enospc = true;
                    break;
                }
                Err(e) => panic!("phase 1 fill error: {e}"),
            }
        }
        assert!(hit_enospc, "expected ENOSPC during phase 1");

        // Delete 4 chunks on shard 0 to recover space.
        let dels: Vec<(u16, ChunkId)> = live.keys().take(4).copied().collect();
        for (shard, cid) in dels {
            stores[0].delete_in_pool(shard, 0, cid).unwrap();
            live.remove(&(shard, cid));
        }
        stores[0].quiesce().unwrap();

        // Recover by writing to shard 5 (lane 1) using reclaimed zones.
        for _ in 0..2 {
            let cid = next_cid;
            next_cid += 1;
            let payload = deterministic_payload(cid, zone_bytes as usize);
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut ok = false;
            while Instant::now() < deadline {
                stores[1].drain_standby();
                match put_chunk_sync(&mut stores[1], 5, cid, &payload) {
                    Ok(()) => {
                        ok = true;
                        live.insert((5, cid), payload);
                        break;
                    }
                    Err(e) if is_enospc(&e) => std::thread::sleep(Duration::from_millis(2)),
                    Err(e) => panic!("phase 1 recovery write failed: {e}"),
                }
            }
            assert!(ok, "phase 1 recovery write should succeed on lane 1");
        }

        // Write a few mixed small packed chunks.
        for shard in [0u16, 5, 11] {
            let lane = (shard as usize) % 4;
            let cid = next_cid;
            next_cid += 1;
            let payload = deterministic_payload(cid, 8192);
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut ok = false;
            while Instant::now() < deadline {
                stores[lane].drain_standby();
                match put_chunk_sync(&mut stores[lane], shard, cid, &payload) {
                    Ok(()) => {
                        ok = true;
                        live.insert((shard, cid), payload);
                        break;
                    }
                    Err(e) if is_enospc(&e) => std::thread::sleep(Duration::from_millis(2)),
                    Err(e) => panic!("phase 1 small write failed: {e}"),
                }
            }
            assert!(ok, "phase 1 small write on shard {shard} should succeed");
        }

        verify_all(&stores, &live);
        for s in &mut stores {
            s.quiesce().unwrap();
        }
        drop(stores);
        mgr.shutdown();
    }
    assert_eq!(fsck_extent_store(&tmp.path).unwrap().chunk_count, live.len() as u64);

    // Phase 2: K=1
    {
        let (mgr, mut stores) = open_lanes(&tmp.path, 1).unwrap();
        verify_all(&stores, &live);
        let del = *live.keys().find(|&&(s, _)| s == 0).unwrap();
        stores[0].delete_in_pool(del.0, 0, del.1).unwrap();
        live.remove(&del);
        stores[0].quiesce().unwrap();
        for s in &mut stores {
            s.quiesce().unwrap();
        }
        drop(stores);
        mgr.shutdown();
    }
    assert_eq!(fsck_extent_store(&tmp.path).unwrap().chunk_count, live.len() as u64);

    // Phase 3: K=2
    {
        let (mgr, mut stores) = open_lanes(&tmp.path, 2).unwrap();
        verify_all(&stores, &live);
        let cid = next_cid;
        let payload = deterministic_payload(cid, 64 * 1024);
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut ok = false;
        while Instant::now() < deadline {
            stores[1].drain_standby();
            match put_chunk_sync(&mut stores[1], 7, cid, &payload) {
                Ok(()) => {
                    ok = true;
                    live.insert((7, cid), payload);
                    break;
                }
                Err(e) if is_enospc(&e) => std::thread::sleep(Duration::from_millis(2)),
                Err(e) => panic!("phase 3 write failed: {e}"),
            }
        }
        assert!(ok, "phase 3 write on shard 7 should succeed");
        verify_all(&stores, &live);
        for s in &mut stores {
            s.quiesce().unwrap();
        }
        drop(stores);
        mgr.shutdown();
    }
    assert_eq!(fsck_extent_store(&tmp.path).unwrap().chunk_count, live.len() as u64);

    // Phase 4: K=4
    {
        let (mgr, mut stores) = open_lanes(&tmp.path, 4).unwrap();
        verify_all(&stores, &live);
        for s in &mut stores {
            s.quiesce().unwrap();
        }
        drop(stores);
        mgr.shutdown();
    }
    assert_eq!(fsck_extent_store(&tmp.path).unwrap().chunk_count, live.len() as u64);
}
