//! Storage-only multi-lane benchmark on a raw device or file.
//! Measures K = 1, 2, 4 lane scaling using `BlockDevice` (`io_uring`,
//! `O_DIRECT`, `ReadFixed`), `LaneZoneAllocator`, coalesced `Staging`
//! write batches, and framed `wal` metadata writes — zero network.

use std::sync::Arc;
use std::time::{Duration, Instant};

use diskio::device::{AlignedBuf, AlignedBufPool, BlockDevice, DevCompletion, DeviceConfig, FlushPolicy, IoMode};
use diskio::extent_alloc::{ExtentList, LaneZoneAllocator};
use diskio::unit_manager::{DeviceClass, OsDiscarder, UnitManagerConfig, UnitManagerHandle};
use diskio::wal::{encode_wal_batch, WalRecord};
use std::os::unix::io::AsRawFd;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let path = args.get(1).map(|s| s.as_str()).unwrap_or("/dev/nvme0n1p4");
    let lanes: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(4);
    let block_size: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(4096);
    let mode = args.get(4).map(|s| s.to_string()).unwrap_or_else(|| "write".to_string());
    let secs: u64 = args.get(5).and_then(|s| s.parse().ok()).unwrap_or(5);
    let batch_size: usize = args.get(6).and_then(|s| s.parse().ok()).unwrap_or(1);

    let zone_bytes: u64 = 16 * 1024 * 1024;
    let total_zones: u32 = 256; // 4 GiB working set
    let data_offset: u64 = 64 * 1024 * 1024; // reserve first 64 MiB for WAL

    let f = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
    let fd = f.as_raw_fd();
    let um_cfg = UnitManagerConfig {
        alloc_unit_bytes: zone_bytes,
        data_offset,
        unit_count: total_zones,
        lane_count: lanes,
        standby_target: 32,
        ring_capacity: 256,
    };
    let (mgr, mut caches) =
        UnitManagerHandle::spawn(um_cfg, Box::new(OsDiscarder::new(fd, DeviceClass::Nvme, false)), &[]);

    let barrier = Arc::new(std::sync::Barrier::new(lanes));
    let mut handles = Vec::new();
    let total_ops = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let total_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));

    for lane in 0..lanes {
        let mut cache = caches.remove(0);
        let b = barrier.clone();
        let ops_acc = total_ops.clone();
        let bytes_acc = total_bytes.clone();
        let p = path.to_string();
        let mode = mode.clone();
        handles.push(std::thread::spawn(move || {
            let cfg = DeviceConfig {
                path: p.into(),
                flush_policy: FlushPolicy::None,
                mode: IoMode::Direct,
                ..Default::default()
            };
            let dev = BlockDevice::open_for_lane(&cfg).unwrap();
            let mut alloc = LaneZoneAllocator::new(zone_bytes);
            for _ in 0..50 {
                cache.drain_grants();
                if cache.standby_len() >= 16 {
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
            }

            let pool = AlignedBufPool::new(block_size * batch_size, 128);
            let mut comps = Vec::with_capacity(128);
            let mut inflight = 0usize;
            let max_inflight = 64usize;
            let wal_base = lane as u64 * 16 * 1024 * 1024;
            let mut wal_off = 0u64;
            let mut wal_seq = 0u64;
            let mut wal_buf = Vec::with_capacity(4096);
            let mut wal_recs = Vec::with_capacity(batch_size);
            let blocks_per_op = (block_size / 4096) as u32;
            let blocks_per_batch = blocks_per_op * batch_size as u32;
            let lane_base_off = data_offset + (lane as u64 * (total_zones as u64 / lanes as u64)) * zone_bytes;
            let lane_span = (total_zones as u64 / lanes as u64) * zone_bytes;
            let mut read_cursor = 0u64;
            let mut ops = 0u64;
            let mut bytes = 0u64;
            let mut chunk_id = 0u128;

            b.wait();
            let start = Instant::now();
            let deadline = start + Duration::from_secs(secs);

            while Instant::now() < deadline {
                if mode == "write" {
                    while inflight < max_inflight {
                        let off = lane_base_off + read_cursor;
                        read_cursor = (read_cursor + (block_size * batch_size) as u64)
                            % (lane_span - (block_size * batch_size) as u64);
                        let ext = match alloc.alloc_packed(lane as u16, blocks_per_batch, &mut cache) {
                            Ok(e) => {
                                let _ = e;
                                e
                            }
                            Err(_) => {
                                let _ = &mut alloc;
                                break;
                            }
                        };
                        let buf = Arc::new(pool.acquire(block_size * batch_size));
                        if dev.submit_write(off, buf, block_size * batch_size).is_err() {
                            alloc.free_extents(&ExtentList::Single(ext), &mut cache);
                            break;
                        }
                        alloc.free_extents(&ExtentList::Single(ext), &mut cache);
                        if batch_size > 1 {
                            wal_recs.clear();
                            for _ in 0..batch_size {
                                chunk_id += 1;
                                wal_recs.push(WalRecord::Put {
                                    pool_id: 0,
                                    chunk_id,
                                    len: block_size as u64,
                                    sealed: true,
                                    crc: 0,
                                    extents: ExtentList::Single(ext),
                                });
                            }
                            wal_seq += 1;
                            wal_buf.clear();
                            let wlen = encode_wal_batch(wal_seq, &wal_recs, &mut wal_buf);
                            let mut wabuf = AlignedBuf::uninit(wlen);
                            wabuf.as_mut_slice()[..wlen].copy_from_slice(&wal_buf[..wlen]);
                            let _ = dev.submit_write(wal_base + wal_off, Arc::new(wabuf), wlen);
                            wal_off = (wal_off + wlen as u64) % (16 * 1024 * 1024 - wlen as u64);
                            inflight += 1;
                        }
                        inflight += 1;
                    }
                    cache.drain_grants();
                } else {
                    while inflight < max_inflight {
                        let off = lane_base_off + read_cursor;
                        read_cursor = (read_cursor + block_size as u64) % (lane_span - block_size as u64);
                        if dev.submit_read_auto(off, block_size, None).is_err() {
                            break;
                        }
                        inflight += 1;
                    }
                }
                dev.submit_pending_now();
                comps.clear();
                dev.poll_completions_into(&mut comps);
                for c in comps.drain(..) {
                    inflight = inflight.saturating_sub(1);
                    match c {
                        DevCompletion::Write { result: Ok(()), .. } => {
                            ops += batch_size as u64;
                            bytes += (block_size * batch_size) as u64;
                        }
                        DevCompletion::Read { result: Ok(_), .. }
                        | DevCompletion::ReadFixed { result: Ok(_), .. } => {
                            ops += 1;
                            bytes += block_size as u64;
                        }
                        _ => {}
                    }
                }
            }
            ops_acc.fetch_add(ops, std::sync::atomic::Ordering::Relaxed);
            bytes_acc.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }));
    }

    for h in handles {
        h.join().unwrap();
    }
    mgr.shutdown();

    let ops = total_ops.load(std::sync::atomic::Ordering::Relaxed);
    let bytes = total_bytes.load(std::sync::atomic::Ordering::Relaxed);
    let ops_s = ops as f64 / secs as f64;
    let gbs = bytes as f64 / secs as f64 / (1024.0 * 1024.0 * 1024.0);
    println!("lanes={lanes} mode={mode} bs={block_size} batch={batch_size} ops/s={ops_s:.0} BW={gbs:.2}GB/s");
}
