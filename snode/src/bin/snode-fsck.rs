//! snode-fsck: inspect and recover chunk data from a `DiskFs`
//! segment image without running a server.
//!
//! ```text
//! snode-fsck format  <image> [--gib N]    create a fresh image (25 GiB default geometry)
//! snode-fsck check   <image> [--repair]   verify; optionally rewrite a bad superblock slot
//! snode-fsck list    <image>              print chunk ids (hex, sorted)
//! snode-fsck get     <image> <id-hex> [out-file]
//! snode-fsck extract <image> <dir>        write every chunk as <dir>/<hex>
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

use diskio::{DeviceConfig, FlushPolicy, IoMode, SegmentStore, StoreConfig};
use snode::hex_of;

const USAGE: &str = "usage: snode-fsck <format|check|list|get|extract> <image> [args]
  format  <image> [--gib N]     create/format an image (25 GiB default)
  check   <image> [--repair]   verify superblocks, records, commits, index
  list    <image>              print chunk ids (hex, sorted)
  get     <image> <id-hex> [out-file]
  extract <image> <dir>        write all chunks as <dir>/<hex> files";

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
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}
