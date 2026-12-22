//! snode-fsck: format and verify MZEX sharded extent stores without
//! running a server.
//!
//! Subcommands:
//!   format (alias: extent-format)              format an MZEX extent store by size
//!   format-extent                              format an MZEX extent store by unit count
//!   fsck (aliases: check, extent-fsck, check-extent)
//!                                              verify superblocks, shards, and disjoint UnitIds
//!   populate-extent                            populate an MZEX extent store with test chunks
//!
//! Exit codes: 0 ok, 1 verification problems / io error, 2 usage.

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::error::ErrorKind;
use clap::{Parser, Subcommand, ValueEnum};
use diskio::{format_extent_store, fsck_extent_store, DeviceClass, ExtentFormatConfig};
use snode::device_guard::{lock_and_validate_extent_device, validate_target_before_format};

#[derive(Clone, Copy, Debug, ValueEnum)]
enum DeviceClassArg {
    Nvme,
    Zns,
    #[value(name = "cmrhdd")]
    CmrHdd,
    #[value(name = "hmsmr")]
    HmSmr,
}

impl From<DeviceClassArg> for DeviceClass {
    fn from(arg: DeviceClassArg) -> Self {
        match arg {
            DeviceClassArg::Nvme => DeviceClass::Nvme,
            DeviceClassArg::Zns => DeviceClass::Zns,
            DeviceClassArg::CmrHdd => DeviceClass::CmrHdd,
            DeviceClassArg::HmSmr => DeviceClass::HmSmr,
        }
    }
}

fn parse_positive_u16(s: &str) -> Result<u16, String> {
    let n: u16 = s.parse().map_err(|_| format!("invalid value {s:?}"))?;
    if n == 0 {
        return Err("value must be > 0".to_string());
    }
    Ok(n)
}

fn parse_positive_u32(s: &str) -> Result<u32, String> {
    let n: u32 = s.parse().map_err(|_| format!("invalid value {s:?}"))?;
    if n == 0 {
        return Err("value must be > 0".to_string());
    }
    Ok(n)
}

fn parse_positive_u64(s: &str) -> Result<u64, String> {
    let n: u64 = s.parse().map_err(|_| format!("invalid value {s:?}"))?;
    if n == 0 {
        return Err("value must be > 0".to_string());
    }
    Ok(n)
}

const MAX_POPULATE_CHUNK_MIB: usize = 64;

fn parse_positive_usize(s: &str) -> Result<usize, String> {
    let n: usize = s.parse().map_err(|_| format!("invalid value {s:?}"))?;
    if n == 0 {
        return Err("value must be > 0".to_string());
    }
    Ok(n)
}

fn parse_chunk_mib(s: &str) -> Result<usize, String> {
    let n = parse_positive_usize(s)?;
    if n > MAX_POPULATE_CHUNK_MIB {
        return Err(format!(
            "invalid --chunk-mib {n} (must be in 1..={MAX_POPULATE_CHUNK_MIB})"
        ));
    }
    Ok(n)
}

fn parse_unit_kb(s: &str) -> Result<u64, String> {
    let k: u64 = s.parse().map_err(|_| format!("invalid --unit-kb {s:?}"))?;
    if k == 0 || !k.is_multiple_of(4) {
        return Err(format!(
            "invalid --unit-kb {s:?} (must be positive multiple of 4)"
        ));
    }
    Ok(k)
}

#[derive(Debug, Parser)]
#[command(
    name = "snode-fsck",
    about = "Format and verify MZEX sharded extent stores without running a server"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Format an MZEX extent store sized in MiB
    #[command(visible_alias = "extent-format")]
    Format {
        image: PathBuf,
        #[arg(long, default_value_t = 64, value_parser = parse_positive_u64)]
        size_mb: u64,
        #[arg(long, value_parser = parse_positive_u16)]
        shards: Option<u16>,
        #[arg(long, default_value_t = 4096, value_parser = parse_unit_kb)]
        unit_kb: u64,
        #[arg(long, value_enum, default_value_t = DeviceClassArg::Nvme)]
        class: DeviceClassArg,
        #[arg(long = "meta-mib", alias = "shard-meta-mb", default_value_t = 0)]
        meta_mib: u64,
    },
    /// Format an MZEX extent store sized in allocation units
    FormatExtent {
        image: PathBuf,
        #[arg(long, value_enum, default_value_t = DeviceClassArg::Nvme)]
        class: DeviceClassArg,
        #[arg(long, value_parser = parse_positive_u16)]
        shards: Option<u16>,
        #[arg(long, default_value_t = 4, value_parser = parse_positive_u64)]
        unit_mib: u64,
        #[arg(long, default_value_t = 512, value_parser = parse_positive_u32)]
        units: u32,
        #[arg(long = "meta-mib", alias = "shard-meta-mb", default_value_t = 0)]
        meta_mib: u64,
    },
    /// Verify MZEX superblocks, shards, and disjoint UnitIds
    #[command(visible_aliases = ["check", "extent-fsck", "check-extent"])]
    Fsck { image: PathBuf },
    /// Populate an MZEX extent store with deterministic test chunks
    PopulateExtent {
        image: PathBuf,
        #[arg(long, default_value_t = 512)]
        chunks: u32,
        #[arg(long, default_value_t = 4, value_parser = parse_chunk_mib)]
        chunk_mib: usize,
    },
}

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

fn guard_before_format(path: &Path) -> io::Result<Option<snode::device_guard::DeviceLock>> {
    validate_target_before_format(path)?;
    if path.exists() {
        Ok(Some(lock_and_validate_extent_device(path, true)?))
    } else {
        Ok(None)
    }
}

fn run_format(
    path: &Path,
    device_class: DeviceClass,
    shard_count: Option<u16>,
    alloc_unit_bytes: u64,
    unit_count: u32,
    meta_mib: u64,
) -> ExitCode {
    let _dev_lock = match guard_before_format(path) {
        Ok(lock) => lock,
        Err(e) => return err_exit(&e),
    };
    let effective_shards =
        shard_count.unwrap_or_else(|| diskio::default_shard_count(device_class));
    let total_bytes = unit_count as u64 * alloc_unit_bytes;
    let shard_meta_len = resolve_shard_meta_len(meta_mib, total_bytes, effective_shards);
    match format_extent_store(
        path,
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
                "formatted extent store {}: class={device_class:?} shards={} unit={}B units={} total={}B",
                path.display(),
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

fn cmd_populate(path: &Path, chunks: u32, chunk_mib: usize) -> ExitCode {
    if chunk_mib == 0 || chunk_mib > MAX_POPULATE_CHUNK_MIB {
        eprintln!(
            "snode-fsck: invalid --chunk-mib {chunk_mib} (must be in 1..={MAX_POPULATE_CHUNK_MIB})"
        );
        return ExitCode::from(2);
    }
    let pop = (|| -> io::Result<(u32, u64, f64)> {
        let _dev_lock = lock_and_validate_extent_device(path, true)?;
        let report = fsck_extent_store(path)?;
        let shard_count = report.superblock.shard_count as usize;
        let (mgr, mut stores) = diskio::open_lanes(path, 1)?;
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
    let cli = match Cli::try_parse() {
        Ok(c) => c,
        Err(e) => {
            let kind = e.kind();
            let _ = e.print();
            return match kind {
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => ExitCode::SUCCESS,
                _ => ExitCode::from(2),
            };
        }
    };

    match cli.command {
        Command::Format {
            image,
            size_mb,
            shards,
            unit_kb,
            class,
            meta_mib,
        } => {
            let unit_count_u64 = (size_mb * 1024) / unit_kb;
            if unit_count_u64 == 0 || unit_count_u64 > u32::MAX as u64 {
                eprintln!(
                    "snode-fsck: --size-mb {size_mb} with --unit-kb {unit_kb} produces invalid unit_count {unit_count_u64}"
                );
                return ExitCode::from(2);
            }
            run_format(
                &image,
                class.into(),
                shards,
                unit_kb * 1024,
                unit_count_u64 as u32,
                meta_mib,
            )
        }
        Command::FormatExtent {
            image,
            class,
            shards,
            unit_mib,
            units,
            meta_mib,
        } => run_format(
            &image,
            class.into(),
            shards,
            unit_mib * 1024 * 1024,
            units,
            meta_mib,
        ),
        Command::Fsck { image } => match fsck_extent_store(&image) {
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
        },
        Command::PopulateExtent {
            image,
            chunks,
            chunk_mib,
        } => cmd_populate(&image, chunks, chunk_mib),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_mib_validation_rejects_zero_and_oversized() {
        assert_eq!(parse_chunk_mib("1").unwrap(), 1);
        assert_eq!(
            parse_chunk_mib(&MAX_POPULATE_CHUNK_MIB.to_string()).unwrap(),
            MAX_POPULATE_CHUNK_MIB
        );
        assert!(parse_chunk_mib("0").is_err());
        assert!(parse_chunk_mib(&(MAX_POPULATE_CHUNK_MIB + 1).to_string()).is_err());
        assert_eq!(
            cmd_populate(Path::new("/nonexistent"), 1, 0),
            ExitCode::from(2)
        );
        assert_eq!(
            cmd_populate(Path::new("/nonexistent"), 1, MAX_POPULATE_CHUNK_MIB + 1),
            ExitCode::from(2)
        );
    }
}
