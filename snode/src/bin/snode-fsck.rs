//! snode-fsck: format and verify MZEX sharded extent stores without
//! running a server.
//!
//! ```text
//! snode-fsck format          <image> [opts]   format an MZEX extent store
//! snode-fsck extent-format   <image> [opts]   alias for format
//! snode-fsck format-extent   <image> [opts]   alias for format (unit-mib/units form)
//! snode-fsck fsck            <image>          verify MZEX superblocks, shards, and disjoint UnitIds
//! snode-fsck check           <image>          alias for fsck
//! snode-fsck extent-fsck     <image>          alias for fsck
//! snode-fsck check-extent    <image>          alias for fsck
//! snode-fsck populate-extent <image> [opts]   populate an MZEX extent store with test chunks
//! ```
//!
//! Exit codes: 0 ok, 1 verification problems / io error, 2 usage.

// Premium allocator (see snode-bench).
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::io;
use std::path::PathBuf;
use std::process::ExitCode;

use diskio::{format_extent_store, fsck_extent_store, DeviceClass, ExtentFormatConfig};

const USAGE: &str = "usage: snode-fsck <format|extent-format|format-extent|fsck|check|extent-fsck|check-extent|populate-extent> <image> [args]
  format          <image> [--size-mb N] [--shards M] [--unit-kb K] [--class nvme|zns|cmrhdd|hmsmr] [--shard-meta-mb N|--meta-mib N]
  extent-format   <image> [--size-mb N] [--shards M] [--unit-kb K] [--class nvme|zns|cmrhdd|hmsmr] [--shard-meta-mb N|--meta-mib N]
  format-extent   <image> [--class nvme|zns|cmrhdd|hmsmr] [--shards M] [--unit-mib N] [--units N] [--shard-meta-mb N|--meta-mib N]
  fsck            <image>               verify MZEX superblocks, shards, and disjoint UnitIds
  check           <image>               verify MZEX superblocks, shards, and disjoint UnitIds
  extent-fsck     <image>               verify MZEX superblocks, shards, and disjoint UnitIds
  check-extent    <image>               verify MZEX superblocks, shards, and disjoint UnitIds
  populate-extent <image> [--chunks N] [--chunk-mib M]";

fn resolve_shard_meta_len(meta_mib: u64, total_bytes: u64, shard_count: u16) -> u64 {
    if meta_mib > 0 {
        return meta_mib * 1024 * 1024;
    }
    const MIN_META_LEN: u64 = 8 * 1024 * 1024;
    const MAX_META_LEN: u64 = 1024 * 1024 * 1024;
    let raw = (total_bytes / 200) / shard_count.max(1) as u64;
    let aligned = raw & !4095u64;
    aligned.clamp(MIN_META_LEN, MAX_META_LEN)
}

fn err_exit(e: &dyn std::fmt::Display) -> ExitCode {
    eprintln!("snode-fsck: {e}");
    ExitCode::from(1)
}

fn parse_device_class(val: &str) -> Option<DeviceClass> {
    match val {
        "nvme" => Some(DeviceClass::Nvme),
        "zns" => Some(DeviceClass::Zns),
        "cmrhdd" => Some(DeviceClass::CmrHdd),
        "hmsmr" => Some(DeviceClass::HmSmr),
        _ => None,
    }
}

fn cmd_format_size_mb(args: &[String]) -> ExitCode {
    let Some(image) = args.get(1) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let mut device_class = DeviceClass::Nvme;
    let mut size_mb: u64 = 64;
    let mut shard_count: Option<u16> = None;
    let mut unit_kb: u64 = 4096;
    let mut meta_mib: u64 = 0;
    let mut rest = &args[2..];
    while let [flag, val, tail @ ..] = rest {
        match flag.as_str() {
            "--class" => match parse_device_class(val.as_str()) {
                Some(c) => device_class = c,
                None => {
                    eprintln!("snode-fsck: invalid --class {val:?}");
                    return ExitCode::from(2);
                }
            },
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
                Ok(k) if k > 0 && k.is_multiple_of(4) => unit_kb = k,
                _ => {
                    eprintln!(
                        "snode-fsck: invalid --unit-kb {val:?} (must be positive multiple of 4)"
                    );
                    return ExitCode::from(2);
                }
            },
            "--meta-mib" | "--shard-meta-mb" => match val.parse::<u64>() {
                Ok(n) => meta_mib = n,
                _ => {
                    eprintln!("snode-fsck: invalid {flag} {val:?}");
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
    let effective_shards =
        shard_count.unwrap_or_else(|| diskio::default_shard_count(device_class));
    let total_bytes = unit_count_u64 * unit_kb * 1024;
    let shard_meta_len = resolve_shard_meta_len(meta_mib, total_bytes, effective_shards);
    match format_extent_store(
        &PathBuf::from(image),
        &ExtentFormatConfig {
            device_class,
            shard_count,
            alloc_unit_bytes: unit_kb * 1024,
            unit_count: unit_count_u64 as u32,
            shard_meta_len,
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

fn cmd_format_units(args: &[String]) -> ExitCode {
    let Some(image) = args.get(1) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let mut device_class = DeviceClass::Nvme;
    let mut shard_count: Option<u16> = None;
    let mut unit_mib: u64 = 4;
    let mut unit_count: u32 = 512;
    let mut meta_mib: u64 = 0;
    let mut rest = &args[2..];
    while let [flag, val, tail @ ..] = rest {
        match flag.as_str() {
            "--class" => match parse_device_class(val.as_str()) {
                Some(c) => device_class = c,
                None => {
                    eprintln!("{USAGE}");
                    return ExitCode::from(2);
                }
            },
            "--shards" => shard_count = Some(val.parse().expect("invalid --shards")),
            "--unit-mib" => unit_mib = val.parse().expect("invalid --unit-mib"),
            "--units" => unit_count = val.parse().expect("invalid --units"),
            "--meta-mib" | "--shard-meta-mb" => meta_mib = val.parse().expect("invalid --shard-meta-mb"),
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
    let effective_shards =
        shard_count.unwrap_or_else(|| diskio::default_shard_count(device_class));
    let alloc_unit_bytes = unit_mib * 1024 * 1024;
    let total_bytes = unit_count as u64 * alloc_unit_bytes;
    let shard_meta_len = resolve_shard_meta_len(meta_mib, total_bytes, effective_shards);
    match format_extent_store(
        &PathBuf::from(image),
        &ExtentFormatConfig {
            device_class,
            shard_count,
            alloc_unit_bytes,
            unit_count,
            shard_meta_len,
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

fn cmd_fsck(args: &[String]) -> ExitCode {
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

fn cmd_populate(args: &[String]) -> ExitCode {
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
    if !rest.is_empty() {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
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
            println!(
                "populated {n} chunks ({} MiB) at {gbs:.2} GB/s",
                bytes / (1024 * 1024)
            );
            ExitCode::SUCCESS
        }
        Err(e) => err_exit(&e),
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = args.first().map(String::as_str) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    match cmd {
        "format" | "extent-format" => cmd_format_size_mb(&args),
        "format-extent" => cmd_format_units(&args),
        "fsck" | "check" | "extent-fsck" | "check-extent" => cmd_fsck(&args),
        "populate-extent" => cmd_populate(&args),
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}
