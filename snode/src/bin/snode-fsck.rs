//! snode-fsck: inspect and recover chunk data from a `DiskFs`
//! segment image without running a server.
//!
//! ```text
//! snode-fsck format        <image> [--gib N]    create a fresh image (25 GiB default geometry)
//! snode-fsck check         <image> [--repair]   verify; optionally rewrite a bad superblock slot
//! snode-fsck compact       <image>              compact/GC sealed segments offline and verify
//! snode-fsck list          <image>              print chunk ids (hex, sorted)
//! snode-fsck get           <image> <id-hex> [out-file]
//! snode-fsck extract       <image> <dir>        write every chunk as <dir>/<hex>
//! snode-fsck format-extent <image> [opts]       format an MZEX extent store
//! snode-fsck populate-extent <image> [opts]     populate an MZEX extent store with test chunks
//! snode-fsck check-extent  <image>              verify MZEX superblocks, shards, and disjoint UnitIds
//! ```
//!
//! `extract` output is the TestFs layout (one file per chunk id), so
//! an extracted directory can be served by the file-per-chunk
//! backend unchanged. Exit codes: 0 ok, 1 verification problems /
//! not found / io error, 2 usage.

// Premium allocator (see snode-bench).
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use diskio::{
    format_extent_store, fsck_extent_store, DeviceClass, DeviceConfig, ExtentFormatConfig,
    FlushPolicy, IoMode, SegmentStore, StoreConfig,
};
use snode::hex_of;

const USAGE: &str = "usage: snode-fsck <format|check|compact|list|get|extract|format-extent|populate-extent|check-extent|extent-format|extent-fsck> <image> [args]
  format          <image> [--gib N]     create/format an image (25 GiB default)
  check           <image> [--repair]    verify superblocks, records, commits, index
  compact         <image>               compact/GC sealed segments offline and verify
  list            <image>               print chunk ids (hex, sorted)
  get             <image> <id-hex> [out-file]
  extract         <image> <dir>         write all chunks as <dir>/<hex> files
  format-extent   <image> [--class nvme|zns|cmrhdd|hmsmr] [--shards M] [--unit-mib N] [--units N] [--meta-mib N]
  populate-extent <image> [--chunks N] [--size BYTES]
  check-extent    <image>               verify MZEX superblocks, shards, and disjoint UnitIds
  extent-format   <image> [--size-mb N] [--shards M] [--unit-kb K]
  extent-fsck     <image>               verify MZEX superblocks, shards, and disjoint UnitIds";

fn ro_cfg(image: &str) -> DeviceConfig {
    DeviceConfig {
        path: PathBuf::from(image),
        mode: IoMode::Direct,
        read_only: true,
        create_bytes: None,
        nsid: 1,
        flush_policy: FlushPolicy::Fsync,
    }
}

fn parse_hex_id(s: &str) -> Option<[u8; 16]> {
    if s.len() != 32 {
        return None;
    }
    let mut id = [0u8; 16];
    for (i, pair) in s.as_bytes().chunks(2).enumerate() {
        let hi = (pair[0] as char).to_digit(16)? as u8;
        let lo = (pair[1] as char).to_digit(16)? as u8;
        id[i] = hi * 16 + lo;
    }
    Some(id)
}

fn open_ro(image: &str) -> io::Result<SegmentStore> {
    SegmentStore::open(&ro_cfg(image), StoreConfig::default())
}

fn err_exit(e: &dyn std::fmt::Display) -> ExitCode {
    eprintln!("snode-fsck: {e}");
    ExitCode::from(1)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = args.first().map(String::as_str) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    match cmd {
        "format" => {
            let Some(image) = args.get(1) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            // Optional `--gib N`: format an N GiB image (small read
            // stores); without it the default geometry (25 GiB)
            // applies. Open reads the real geometry back from the
            // superblock, so only the format needs the knob.
            let mut store_cfg = StoreConfig::default();
            let mut rest = &args[2..];
            while let [flag, val, tail @ ..] = rest {
                if flag.as_str() != "--gib" {
                    eprintln!("{USAGE}");
                    return ExitCode::from(2);
                }
                match val.parse::<u64>() {
                    Ok(g) if (1..).contains(&g) => {
                        store_cfg.total_bytes = g * 1024 * 1024 * 1024;
                    }
                    _ => {
                        eprintln!("{USAGE}");
                        return ExitCode::from(2);
                    }
                }
                rest = tail;
            }
            match SegmentStore::format_new(
                &DeviceConfig {
                    path: PathBuf::from(image),
                    mode: IoMode::Direct,
                    read_only: false,
                    create_bytes: None,
                    nsid: 1,
                    flush_policy: FlushPolicy::Fsync,
                },
                store_cfg,
            ) {
                Ok(_) => {
                    println!("formatted {image}");
                    ExitCode::SUCCESS
                }
                Err(e) => err_exit(&e),
            }
        }
        "check" => {
            let Some(image) = args.get(1) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            let repair = args.iter().any(|a| a == "--repair");
            match SegmentStore::fsck(&PathBuf::from(image), IoMode::Direct, repair) {
                Ok(r) => {
                    println!("superblock:     {}", r.superblock);
                    println!("segments:       {} scanned", r.segments_scanned);
                    println!(
                        "records:        {} ok, {} corrupt",
                        r.records_ok, r.records_corrupt
                    );
                    println!(
                        "commits:        {} ok, {} corrupt",
                        r.commits_ok, r.commits_corrupt
                    );
                    println!("orphans:        {}", r.orphans);
                    println!("index entries:  {}", r.index_entries);
                    println!(
                        "recovery:       {} applied, {} orphans, {}ms",
                        r.recover_applied, r.recover_orphans, r.recover_ms
                    );
                    println!(
                        "live mismatch:  {}",
                        if r.live_bytes_mismatch { "YES" } else { "no" }
                    );
                    if r.problems.is_empty() {
                        println!("problems:       none");
                        ExitCode::SUCCESS
                    } else {
                        for p in &r.problems {
                            println!("problem:        {p}");
                        }
                        ExitCode::from(1)
                    }
                }
                Err(e) => err_exit(&e),
            }
        }
        "compact" => {
            let Some(image) = args.get(1) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            let run = (|| -> io::Result<(diskio::store::GcState, diskio::store::FsckReport)> {
                let path = PathBuf::from(image);
                let store = SegmentStore::open(
                    &DeviceConfig {
                        path: path.clone(),
                        mode: IoMode::Direct,
                        read_only: false,
                        create_bytes: None,
                        nsid: 1,
                        flush_policy: FlushPolicy::Fsync,
                    },
                    StoreConfig::default(),
                )?;
                let mut gc = diskio::store::GcState::new(0);
                loop {
                    match store.gc_step(&mut gc)? {
                        diskio::store::GcStepResult::Idle => break,
                        diskio::store::GcStepResult::Recycled { .. }
                        | diskio::store::GcStepResult::Compacted { .. } => {}
                    }
                }
                drop(store);
                let report = SegmentStore::fsck(&path, IoMode::Direct, false)?;
                Ok((gc, report))
            })();
            match run {
                Ok((gc, r)) => {
                    println!(
                        "compacted:      {} segments ({} entries, {} bytes moved)",
                        gc.compacted_segments, gc.moved_entries, gc.moved_bytes
                    );
                    println!("recycled:       {} segments", gc.recycled_segments);
                    if r.problems.is_empty() {
                        println!("verify:         ok ({} records)", r.records_ok);
                        ExitCode::SUCCESS
                    } else {
                        for p in &r.problems {
                            println!("problem:        {p}");
                        }
                        ExitCode::from(1)
                    }
                }
                Err(e) => err_exit(&e),
            }
        }
        "list" => {
            let Some(image) = args.get(1) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            match open_ro(image).and_then(|fs| fs.list()) {
                Ok(ids) => {
                    for id in &ids {
                        println!("{}", hex_of(id));
                    }
                    ExitCode::SUCCESS
                }
                Err(e) => err_exit(&e),
            }
        }
        "get" => {
            let (Some(image), Some(id_hex)) = (args.get(1), args.get(2)) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            let Some(id) = parse_hex_id(id_hex) else {
                eprintln!("snode-fsck: bad id (want 32 hex chars): {id_hex}");
                return ExitCode::from(2);
            };
            let found = open_ro(image).and_then(|fs| fs.get(&id));
            match found {
                Ok(Some(data)) => {
                    let write_res = match args.get(3) {
                        Some(out) => std::fs::write(out, &data),
                        None => io::stdout().write_all(&data),
                    };
                    match write_res {
                        Ok(()) => ExitCode::SUCCESS,
                        Err(e) => err_exit(&e),
                    }
                }
                Ok(None) => {
                    eprintln!("snode-fsck: chunk {id_hex} not found");
                    ExitCode::from(1)
                }
                Err(e) => err_exit(&e),
            }
        }
        "extract" => {
            let (Some(image), Some(dir)) = (args.get(1), args.get(2)) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            let extract = (|| -> io::Result<usize> {
                let fs = open_ro(image)?;
                let ids = fs.list()?;
                std::fs::create_dir_all(dir)?;
                let mut n = 0;
                for id in &ids {
                    match fs.get(id)? {
                        Some(data) => {
                            std::fs::write(PathBuf::from(dir).join(hex_of(id)), &data)?;
                            n += 1;
                        }
                        None => return Err(io::Error::new(io::ErrorKind::NotFound, "listed chunk vanished")),
                    }
                }
                Ok(n)
            })();
            match extract {
                Ok(n) => {
                    println!("extracted {n} chunks to {dir}");
                    ExitCode::SUCCESS
                }
                Err(e) => err_exit(&e),
            }
        }
        "format-extent" => {
            let Some(image) = args.get(1) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            let mut device_class = DeviceClass::Nvme;
            let mut shard_count: Option<u16> = None;
            let mut unit_mib: u64 = 4;
            let mut unit_count: u32 = 512;
            let mut meta_mib: u64 = 8;
            let mut rest = &args[2..];
            while let [flag, val, tail @ ..] = rest {
                match flag.as_str() {
                    "--class" => {
                        device_class = match val.as_str() {
                            "nvme" => DeviceClass::Nvme,
                            "zns" => DeviceClass::Zns,
                            "cmrhdd" => DeviceClass::CmrHdd,
                            "hmsmr" => DeviceClass::HmSmr,
                            _ => {
                                eprintln!("{USAGE}");
                                return ExitCode::from(2);
                            }
                        };
                    }
                    "--shards" => shard_count = Some(val.parse().expect("invalid --shards")),
                    "--unit-mib" => unit_mib = val.parse().expect("invalid --unit-mib"),
                    "--units" => unit_count = val.parse().expect("invalid --units"),
                    "--meta-mib" => meta_mib = val.parse().expect("invalid --meta-mib"),
                    _ => {
                        eprintln!("{USAGE}");
                        return ExitCode::from(2);
                    }
                }
                rest = tail;
            }
            match format_extent_store(
                &PathBuf::from(image),
                &ExtentFormatConfig {
                    device_class,
                    shard_count,
                    alloc_unit_bytes: unit_mib * 1024 * 1024,
                    unit_count,
                    shard_meta_len: meta_mib * 1024 * 1024,
                },
            ) {
                Ok(sb) => {
                    println!(
                        "formatted extent store {image}: class={device_class:?} shards={} unit={}B units={} total={}B",
                        sb.shard_count,
                        sb.alloc_unit_bytes,
                        sb.unit_count,
                        sb.total_bytes()
                    );
                    ExitCode::SUCCESS
                }
                Err(e) => err_exit(&e),
            }
        }
        "check-extent" | "extent-fsck" => {
            let Some(image) = args.get(1) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            match fsck_extent_store(&PathBuf::from(image)) {
                Ok(r) => {
                    println!(
                        "extent store ok: shards={} unit={}B chunks={} used_units={} free_units={}",
                        r.superblock.shard_count,
                        r.superblock.alloc_unit_bytes,
                        r.chunk_count,
                        r.used_units,
                        r.free_units
                    );
                    ExitCode::SUCCESS
                }
                Err(e) => err_exit(&e),
            }
        }
        "extent-format" => {
            let Some(image) = args.get(1) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            let mut size_mb: u64 = 64;
            let mut shard_count: Option<u16> = None;
            let mut unit_kb: u64 = 4096;
            let mut rest = &args[2..];
            while let [flag, val, tail @ ..] = rest {
                match flag.as_str() {
                    "--size-mb" => match val.parse::<u64>() {
                        Ok(n) if n > 0 => size_mb = n,
                        _ => {
                            eprintln!("snode-fsck: invalid --size-mb {val:?}");
                            return ExitCode::from(2);
                        }
                    },
                    "--shards" => match val.parse::<u16>() {
                        Ok(m) if m > 0 => shard_count = Some(m),
                        _ => {
                            eprintln!("snode-fsck: invalid --shards {val:?}");
                            return ExitCode::from(2);
                        }
                    },
                    "--unit-kb" => match val.parse::<u64>() {
                        Ok(k) if k > 0 && k % 4 == 0 => unit_kb = k,
                        _ => {
                            eprintln!("snode-fsck: invalid --unit-kb {val:?} (must be positive multiple of 4)");
                            return ExitCode::from(2);
                        }
                    },
                    _ => {
                        eprintln!("{USAGE}");
                        return ExitCode::from(2);
                    }
                }
                rest = tail;
            }
            if !rest.is_empty() {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            }
            let unit_count_u64 = (size_mb * 1024) / unit_kb;
            if unit_count_u64 == 0 || unit_count_u64 > u32::MAX as u64 {
                eprintln!(
                    "snode-fsck: --size-mb {size_mb} with --unit-kb {unit_kb} produces invalid unit_count {unit_count_u64}"
                );
                return ExitCode::from(2);
            }
            match format_extent_store(
                &PathBuf::from(image),
                &ExtentFormatConfig {
                    device_class: DeviceClass::Nvme,
                    shard_count,
                    alloc_unit_bytes: unit_kb * 1024,
                    unit_count: unit_count_u64 as u32,
                    shard_meta_len: 8 * 1024 * 1024,
                },
            ) {
                Ok(sb) => {
                    println!(
                        "formatted extent store {image}: shards={} unit={}B units={} total={}B",
                        sb.shard_count,
                        sb.alloc_unit_bytes,
                        sb.unit_count,
                        sb.total_bytes()
                    );
                    ExitCode::SUCCESS
                }
                Err(e) => err_exit(&e),
            }
        }
        "populate-extent" => {
            let Some(image) = args.get(1) else {
                eprintln!("{USAGE}");
                return ExitCode::from(2);
            };
            let mut chunks: u32 = 512;
            let mut chunk_mib: usize = 4;
            let mut rest = &args[2..];
            while let [flag, val, tail @ ..] = rest {
                match flag.as_str() {
                    "--chunks" => chunks = val.parse().expect("invalid --chunks"),
                    "--chunk-mib" => chunk_mib = val.parse().expect("invalid --chunk-mib"),
                    _ => {
                        eprintln!("{USAGE}");
                        return ExitCode::from(2);
                    }
                }
                rest = tail;
            }
            let pop = (|| -> io::Result<(u32, u64, f64)> {
                let path = PathBuf::from(image);
                let report = fsck_extent_store(&path)?;
                let shard_count = report.superblock.shard_count as usize;
                let (mgr, mut stores) = diskio::open_lanes(&path, 1)?;
                let st = &mut stores[0];
                let data = vec![0xA5u8; chunk_mib * 1024 * 1024];
                let t0 = std::time::Instant::now();
                for i in 0..chunks {
                    let target_shard = (i as usize) % shard_count;
                    let mut id = [0x5Au8; 16];
                    id[..8].copy_from_slice(&(i as u64).to_le_bytes());
                    let mut nonce: u64 = 0;
                    let cid = loop {
                        id[8..16].copy_from_slice(&nonce.to_le_bytes());
                        let cid = u128::from_le_bytes(id);
                        if snode::cluster_caps::chunk_shard(
                            cid,
                            snode::cluster_caps::DEFAULT_PG_COUNT,
                            shard_count,
                        ) == target_shard
                        {
                            break cid;
                        }
                        nonce += 1;
                    };
                    st.drain_standby();
                    st.put_whole(target_shard as u16, cid, &data)?;
                }
                st.sync()?;
                let secs = t0.elapsed().as_secs_f64();
                drop(stores);
                drop(mgr);
                let bytes = chunks as u64 * data.len() as u64;
                Ok((chunks, bytes, bytes as f64 / secs.max(1e-9) / 1e9))
            })();
            match pop {
                Ok((n, bytes, gbs)) => {
                    println!("populated {n} chunks ({} MiB) at {gbs:.2} GB/s", bytes / (1024 * 1024));
                    ExitCode::SUCCESS
                }
                Err(e) => err_exit(&e),
            }
        }
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}
