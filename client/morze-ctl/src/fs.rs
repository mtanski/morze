//! Distributed filesystem (`lfsnode` + `snode`) subcommands for `morze-ctl`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::Subcommand;
use cnode::wire::Anchor;
use cnode::{ChunkId, PoolId, ProtectionSpec};
use lfsnode::fsck::{check_cluster, gc_orphan_chunks, FsckIssue, FsckReport};
use lfsnode::model::{CompressionMode, DirEntry, DirSettings, FsProtectionSpec, WriteMode};
use lfsnode::wire::LfsNodeInfo;
use lfsnode::{CnodeCoordClient, SnodeShardStore};
use morze_fs_client::FsClient;
use serde_json::{json, Value};

use crate::format::{format_protection, now_ms, parse_protection};
use crate::CliError;

const DEFAULT_CHUNK_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Subcommand, Debug, Clone)]
pub(crate) enum FsAction {
    /// Initialize the root filesystem shard
    Init { #[arg(long)] meta_pool: u32 },
    /// List directory entries
    Ls { path: String },
    /// Show inode metadata and extents
    Stat { path: String },
    /// Create a directory
    Mkdir { path: String },
    /// Create a file and write data to it
    Put {
        path: String,
        #[arg(long, conflicts_with = "data")]
        file: Option<PathBuf>,
        #[arg(long)]
        data: Option<String>,
    },
    /// Read a file's contents to stdout
    Cat { path: String },
    /// Remove a file
    Rm { path: String },
    /// Remove an empty directory
    Rmdir { path: String },
    /// Get or set directory settings
    Settings {
        path: String,
        #[arg(long)]
        pool: Option<u32>,
        /// Protection spec (e.g. rep:3:2, 3/2, ec:5:2:4096, or ulrc:24:3:3[:4096])
        #[arg(long)]
        rep: Option<String>,
        /// Write mode: rolling or tail
        #[arg(long)]
        write_mode: Option<String>,
        /// Compression mode: none, lz4, or zstd
        #[arg(long)]
        compression: Option<String>,
    },
    /// List filesystem shards
    Shards,
    /// List registered lfsnode servers
    Nodes,
    /// Re-encode a sealed file in-place under a target protection spec
    Reencode {
        path: String,
        /// Target protection spec (e.g. rep:3:2, ec:5:2:4096, or ulrc:24:3:3[:4096])
        #[arg(long)]
        protection: String,
    },
    /// Resume deleting pending GC tombstones left by interrupted unlinks or replacements
    Gc,
    /// Run cluster-wide filesystem consistency check and optional orphan data-chunk GC
    #[command(alias = "check")]
    Fsck {
        /// Reclaim leaked data chunks confirmed by a second fsck pass
        #[arg(long)]
        gc: bool,
        /// Grace period in milliseconds before the second fsck confirmation pass
        #[arg(long, default_value_t = 5000)]
        gc_grace_ms: u64,
        /// Report leaked data chunks that would be considered for GC without deleting them
        #[arg(long)]
        dry_run: bool,
    },
}

pub(crate) fn validate_abs_path(path: &str) -> Result<(), CliError> {
    if path.is_empty() || !path.starts_with('/') {
        return Err(CliError::usage(format!(
            "invalid path '{path}': expected an absolute path starting with '/'"
        )));
    }
    Ok(())
}

pub(crate) fn validate_put_source(file: Option<&PathBuf>, data: Option<&str>) -> Result<(), CliError> {
    match (file, data) {
        (Some(_), Some(_)) => Err(CliError::usage(
            "conflicting flags: specify either --file <path> or --data <string>, not both",
        )),
        (None, None) => Err(CliError::usage(
            "either --file <path> or --data <string> must be provided for `fs put`",
        )),
        _ => Ok(()),
    }
}

pub(crate) fn parse_fs_rep(s: &str) -> Result<FsProtectionSpec, CliError> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(CliError::usage("invalid --rep: value must not be empty"));
    }
    let spec = if trimmed.contains('/') {
        parse_protection(trimmed).map_err(|e| CliError::usage(format!("invalid --rep: {e}")))?
    } else {
        lfsnode::parse_protection_spec(trimmed)
            .map_err(|e| CliError::usage(format!("invalid --rep: {e}")))?
    };
    Ok(cnode_prot_to_fs(&spec))
}

pub(crate) fn parse_target_protection(s: &str) -> Result<ProtectionSpec, CliError> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(CliError::usage("invalid --protection: value must not be empty"));
    }
    lfsnode::parse_protection_spec(trimmed)
        .map_err(|e| CliError::usage(format!("invalid --protection: {e}")))
}

pub(crate) fn parse_write_mode(s: &str) -> Result<WriteMode, CliError> {
    match s.to_ascii_lowercase().as_str() {
        "rolling" => Ok(WriteMode::RollingAppend { target_chunk_bytes: DEFAULT_CHUNK_BYTES }),
        "tail" => Ok(WriteMode::TailAppend { max_chunk_bytes: DEFAULT_CHUNK_BYTES }),
        _ => Err(CliError::usage(format!("invalid --write-mode '{s}': expected rolling or tail"))),
    }
}

pub(crate) fn parse_compression(s: &str) -> Result<CompressionMode, CliError> {
    match s.to_ascii_lowercase().as_str() {
        "none" => Ok(CompressionMode::None),
        "lz4" => Ok(CompressionMode::Lz4),
        "zstd" => Ok(CompressionMode::Zstd),
        _ => Err(CliError::usage(format!(
            "invalid --compression '{s}': expected none, lz4, or zstd"
        ))),
    }
}

fn cnode_prot_to_fs(spec: &ProtectionSpec) -> FsProtectionSpec {
    match *spec {
        ProtectionSpec::Replicate { n, w } => FsProtectionSpec::Replicate { n, w },
        ProtectionSpec::Ec { k, m, stripe_unit } => FsProtectionSpec::Ec { k, m, stripe_unit },
        ProtectionSpec::UniformLrc { k, l, g, stripe_unit } => {
            FsProtectionSpec::UniformLrc { k, l, g, stripe_unit }
        }
    }
}

fn format_fs_protection(spec: &FsProtectionSpec) -> String {
    match spec {
        FsProtectionSpec::Replicate { n, w } => {
            format_protection(&ProtectionSpec::Replicate { n: *n, w: *w })
        }
        FsProtectionSpec::Ec { k, m, stripe_unit } => {
            format_protection(&ProtectionSpec::Ec { k: *k, m: *m, stripe_unit: *stripe_unit })
        }
        FsProtectionSpec::UniformLrc { k, l, g, stripe_unit } => {
            format_protection(&ProtectionSpec::UniformLrc {
                k: *k,
                l: *l,
                g: *g,
                stripe_unit: *stripe_unit,
            })
        }
        FsProtectionSpec::Compose { tail, body } => {
            format!("compose({}, {})", format_fs_protection(tail), format_fs_protection(body))
        }
    }
}

pub(crate) fn validate_fs_action(action: &FsAction) -> Result<(), CliError> {
    match action {
        FsAction::Init { .. } | FsAction::Shards | FsAction::Nodes | FsAction::Gc | FsAction::Fsck { .. } => Ok(()),
        FsAction::Ls { path }
        | FsAction::Stat { path }
        | FsAction::Mkdir { path }
        | FsAction::Cat { path }
        | FsAction::Rm { path }
        | FsAction::Rmdir { path } => validate_abs_path(path),
        FsAction::Put { path, file, data } => {
            validate_abs_path(path)?;
            validate_put_source(file.as_ref(), data.as_deref())
        }
        FsAction::Settings { path, rep, write_mode, compression, .. } => {
            validate_abs_path(path)?;
            if let Some(r) = rep { parse_fs_rep(r)?; }
            if let Some(m) = write_mode { parse_write_mode(m)?; }
            if let Some(c) = compression { parse_compression(c)?; }
            Ok(())
        }
        FsAction::Reencode { path, protection } => {
            validate_abs_path(path)?;
            parse_target_protection(protection)?;
            Ok(())
        }
    }
}

fn build_confirmed_gc_report(first: &FsckReport, second: &FsckReport) -> FsckReport {
    let mut second_leaked: BTreeSet<(PoolId, ChunkId)> = BTreeSet::new();
    let mut issues = Vec::new();
    for issue in &second.issues {
        if let FsckIssue::LeakedDataChunk { pool_id, chunk_id } = *issue {
            second_leaked.insert((pool_id, chunk_id));
        } else {
            issues.push(issue.clone());
        }
    }
    for issue in &first.issues {
        match *issue {
            FsckIssue::LeakedDataChunk { pool_id, chunk_id } => {
                if second_leaked.contains(&(pool_id, chunk_id)) {
                    issues.push(issue.clone());
                }
            }
            ref other if !issues.contains(other) => issues.push(other.clone()),
            _ => {}
        }
    }
    FsckReport {
        shards_checked: second.shards_checked,
        inodes_checked: second.inodes_checked,
        issues,
    }
}

fn count_leaked_data_chunks(report: &FsckReport) -> usize {
    report
        .issues
        .iter()
        .filter(|issue| matches!(issue, FsckIssue::LeakedDataChunk { .. }))
        .count()
}

fn print_json(value: &Value) -> Result<(), CliError> {
    let text = serde_json::to_string_pretty(value).map_err(|e| CliError::runtime(e.to_string()))?;
    println!("{text}");
    Ok(())
}

pub(crate) fn run_fs_from_anchor(action: &FsAction, anchor: &Anchor, json_out: bool) -> Result<(), CliError> {
    validate_fs_action(action)?;
    if let FsAction::Fsck { gc, gc_grace_ms, dry_run } = action {
        return run_fsck(anchor, *gc, *gc_grace_ms, *dry_run, json_out);
    }
    let mut fs_client = FsClient::from_anchor(anchor)
        .map_err(|e| CliError::runtime(format!("failed to init fs client: {e}")))?;
    run_fs(action, &mut fs_client, json_out)
}

fn run_fsck(anchor: &Anchor, gc: bool, gc_grace_ms: u64, dry_run: bool, json_out: bool) -> Result<(), CliError> {
    let coord = CnodeCoordClient::from_anchor(anchor)
        .map_err(|e| CliError::runtime(format!("failed to init cnode coord for fsck: {e}")))?;
    let store = SnodeShardStore::from_anchor(anchor)
        .map_err(|e| CliError::runtime(format!("failed to init snode store for fsck: {e}")))?;
    let report = check_cluster(&coord, &store);
    let leaked_count = count_leaked_data_chunks(&report);
    let reclaimed = if gc && !dry_run {
        let grace = Duration::from_millis(gc_grace_ms);
        if !grace.is_zero() && leaked_count > 0 {
            std::thread::sleep(grace);
        }
        let second = check_cluster(&coord, &store);
        let confirmed = build_confirmed_gc_report(&report, &second);
        gc_orphan_chunks(&store, &confirmed)
            .map_err(|e| CliError::runtime(format!("fs fsck gc failed: {e}")))?
    } else {
        0
    };
    let clean = report.is_clean();
    if json_out {
        let issues: Vec<String> = report.issues.iter().map(|i| format!("{i:?}")).collect();
        let mut payload = json!({
            "clean": clean,
            "checked_at_ms": now_ms(),
            "shards_checked": report.shards_checked,
            "inodes_checked": report.inodes_checked,
            "issues": issues,
            "reclaimed_chunks": reclaimed,
            "dry_run": dry_run,
        });
        if dry_run && gc {
            payload["would_reclaim_chunks"] = json!(leaked_count);
        }
        print_json(&payload)?;
    } else {
        println!(
            "fsck: {} (shards_checked={}, inodes_checked={}, issues={})",
            if clean { "CLEAN" } else { "ISSUES FOUND" },
            report.shards_checked,
            report.inodes_checked,
            report.issues.len()
        );
        for issue in &report.issues {
            println!("  - {issue:?}");
        }
        if gc && dry_run {
            println!("dry-run: would consider {leaked_count} leaked data chunk(s) for gc");
        } else if gc {
            println!("reclaimed {reclaimed} leaked data chunk(s)");
        }
    }
    if !clean {
        return Err(CliError::runtime(format!("fs fsck found {} issue(s)", report.issues.len())));
    }
    Ok(())
}

fn run_fs(action: &FsAction, fs_client: &mut FsClient, json_out: bool) -> Result<(), CliError> {
    match action {
        FsAction::Init { meta_pool } => {
            fs_client.init_root(*meta_pool).map_err(|e| CliError::runtime(format!("fs init failed: {e}")))?;
            if json_out {
                print_json(&json!({ "initialized": true, "meta_pool": meta_pool }))?;
            } else {
                println!("initialized filesystem root shard on pool {meta_pool}");
            }
        }
        FsAction::Ls { path } => {
            let entries = fs_client.readdir(path).map_err(|e| CliError::runtime(format!("fs ls failed: {e}")))?;
            if json_out {
                let out: Vec<Value> = entries
                    .iter()
                    .map(|(name, entry)| match entry {
                        DirEntry::Inode(id) => json!({ "name": name, "type": "inode", "inode": id }),
                        DirEntry::Delegation { child_shard, child_root_inode } => json!({
                            "name": name,
                            "type": "delegation",
                            "child_shard": child_shard,
                            "child_root_inode": child_root_inode,
                        }),
                    })
                    .collect();
                print_json(&Value::Array(out))?;
            } else {
                for (name, entry) in entries {
                    match entry {
                        DirEntry::Inode(id) => println!("{name}\t(inode {id})"),
                        DirEntry::Delegation { child_shard, child_root_inode } => {
                            println!("{name}\t(delegation shard={child_shard} root={child_root_inode})")
                        }
                    }
                }
            }
        }
        FsAction::Stat { path } => {
            let ino = fs_client.stat(path).map_err(|e| CliError::runtime(format!("fs stat failed: {e}")))?;
            if json_out {
                let val = serde_json::to_value(&ino).map_err(|e| CliError::runtime(e.to_string()))?;
                print_json(&val)?;
            } else {
                println!("inode:   {}", ino.id);
                println!("kind:    {:?}", ino.kind);
                println!("parent:  {:?}", ino.parent);
                println!("mode:    {:o}", ino.meta.mode);
                println!("uid:     {}", ino.meta.uid);
                println!("gid:     {}", ino.meta.gid);
                println!("size:    {}", ino.meta.size);
                println!("extents: {}", ino.extents.len());
            }
        }
        FsAction::Mkdir { path } => {
            let id = fs_client.mkdir(path, None).map_err(|e| CliError::runtime(format!("fs mkdir failed: {e}")))?;
            if json_out {
                print_json(&json!({ "path": path, "inode": id }))?;
            } else {
                println!("created directory {path} (inode {id})");
            }
        }
        FsAction::Put { path, file, data } => {
            let bytes = if let Some(ref f) = file {
                std::fs::read(f)
                    .map_err(|e| CliError::runtime(format!("failed to read '{}': {e}", f.display())))?
            } else if let Some(ref d) = data {
                d.as_bytes().to_vec()
            } else {
                return Err(CliError::usage(
                    "either --file <path> or --data <string> must be provided for `fs put`",
                ));
            };
            let inode = fs_client.create(path, None).map_err(|e| CliError::runtime(format!("fs put create failed: {e}")))?;
            let size = fs_client.write_append(path, &bytes).map_err(|e| CliError::runtime(format!("fs put write failed: {e}")))?;
            if json_out {
                print_json(&json!({ "path": path, "inode": inode, "size": size }))?;
            } else {
                println!("wrote {size} bytes to {path} (inode {inode})");
            }
        }
        FsAction::Cat { path } => {
            let bytes = fs_client.read_file(path).map_err(|e| CliError::runtime(format!("fs cat failed: {e}")))?;
            if json_out {
                print_json(&json!({ "path": path, "size": bytes.len(), "data": String::from_utf8_lossy(&bytes) }))?;
            } else {
                let mut stdout = std::io::stdout().lock();
                stdout.write_all(&bytes).map_err(|e| CliError::runtime(format!("stdout write failed: {e}")))?;
                stdout.flush().map_err(|e| CliError::runtime(format!("stdout flush failed: {e}")))?;
            }
        }
        FsAction::Rm { path } => {
            let deleted_chunks = fs_client.unlink_and_gc(path).map_err(|e| CliError::runtime(format!("fs rm failed: {e}")))?;
            if json_out {
                print_json(&json!({ "path": path, "deleted_chunks": deleted_chunks }))?;
            } else {
                println!("removed {path} ({deleted_chunks} chunks deleted)");
            }
        }
        FsAction::Rmdir { path } => {
            fs_client.rmdir(path).map_err(|e| CliError::runtime(format!("fs rmdir failed: {e}")))?;
            if json_out {
                print_json(&json!({ "path": path, "removed": true }))?;
            } else {
                println!("removed directory {path}");
            }
        }
        FsAction::Settings { path, pool, rep, write_mode, compression } => {
            if pool.is_some() || rep.is_some() || write_mode.is_some() || compression.is_some() {
                let settings = DirSettings {
                    pool_id: *pool,
                    default_protection: rep.as_deref().map(parse_fs_rep).transpose()?,
                    default_write_mode: write_mode.as_deref().map(parse_write_mode).transpose()?,
                    commit_mode: None,
                    compression: compression.as_deref().map(parse_compression).transpose()?,
                    split_threshold: None,
                    merge_threshold: None,
                };
                fs_client
                    .set_dir_settings(path, settings.clone())
                    .map_err(|e| CliError::runtime(format!("fs set_dir_settings failed: {e}")))?;
                if json_out {
                    let val = serde_json::to_value(&settings).map_err(|e| CliError::runtime(e.to_string()))?;
                    print_json(&val)?;
                } else {
                    println!("updated settings for {path}");
                }
            } else {
                let resolved = fs_client
                    .get_dir_settings(path)
                    .map_err(|e| CliError::runtime(format!("fs get_dir_settings failed: {e}")))?;
                if json_out {
                    let val = serde_json::to_value(&resolved).map_err(|e| CliError::runtime(e.to_string()))?;
                    print_json(&val)?;
                } else {
                    println!("pool_id:            {:?}", resolved.pool_id);
                    println!("default_protection: {}", format_fs_protection(&resolved.default_protection));
                    println!("default_write_mode: {:?}", resolved.default_write_mode);
                    println!("compression:        {:?}", resolved.compression);
                    println!("split_threshold:    {:?}", resolved.split_threshold);
                    println!("merge_threshold:    {:?}", resolved.merge_threshold);
                }
            }
        }
        FsAction::Shards => run_shards(fs_client, json_out)?,
        FsAction::Nodes => run_nodes(fs_client, json_out)?,
        FsAction::Reencode { path, protection } => {
            let spec = parse_target_protection(protection)?;
            fs_client
                .reencode_file(path, spec)
                .map_err(|e| CliError::runtime(format!("fs reencode failed: {e}")))?;
            if json_out {
                print_json(&json!({ "path": path, "protection": format_protection(&spec) }))?;
            } else {
                println!("reencoded {path} to {}", format_protection(&spec));
            }
        }
        FsAction::Gc => {
            let reclaimed = fs_client
                .resume_pending_gc()
                .map_err(|e| CliError::runtime(format!("fs gc failed: {e}")))?;
            if json_out {
                print_json(&json!({ "reclaimed_chunks": reclaimed }))?;
            } else {
                println!("reclaimed {reclaimed} pending gc chunk(s)");
            }
        }
        FsAction::Fsck { .. } => unreachable!("handled in run_fs_from_anchor"),
    }
    Ok(())
}

fn run_shards(fs_client: &mut FsClient, json_out: bool) -> Result<(), CliError> {
    let shards = fs_client.list_shards().map_err(|e| CliError::runtime(format!("fs shards failed: {e}")))?;
    let nodes = fs_client.discover_nodes().unwrap_or_default();
    let node_map: BTreeMap<u64, &LfsNodeInfo> = nodes.iter().map(|n| (n.node_id, n)).collect();
    let mut shard_counts: BTreeMap<u64, usize> = BTreeMap::new();
    let shard_rows: Vec<(Value, Option<usize>, String)> = shards
        .iter()
        .map(|s| {
            let (lane, lane_addr) = match s.leader_lfsnode.and_then(|id| node_map.get(&id)) {
                Some(info) => {
                    *shard_counts.entry(info.node_id).or_default() += 1;
                    let l = s.shard_id as usize % info.lane_addrs.len().max(1);
                    let addr = info.lane_addrs.get(l).cloned().unwrap_or_else(|| info.addr.clone());
                    (Some(l), addr)
                }
                None => (None, "-".to_string()),
            };
            let mut val = serde_json::to_value(s).unwrap_or(Value::Null);
            if let Some(obj) = val.as_object_mut() {
                obj.insert("lane".to_string(), json!(lane));
                obj.insert("lane_addr".to_string(), json!(lane_addr));
            }
            (val, lane, lane_addr)
        })
        .collect();
    if json_out {
        let payload = json!({
            "shards": shard_rows.into_iter().map(|(v, _, _)| v).collect::<Vec<_>>(),
            "nodes": nodes.iter().map(|n| json!({
                "node_id": n.node_id,
                "addr": n.addr,
                "lanes": n.lane_addrs.len().max(1),
                "lane_addrs": n.lane_addrs,
                "shards": shard_counts.get(&n.node_id).copied().unwrap_or(0),
            })).collect::<Vec<_>>(),
        });
        print_json(&payload)?;
    } else {
        println!(
            "{:<8} {:<10} {:<10} {:<10} {:<12} {:<8} {:<6} {}",
            "SHARD", "PARENT", "ROOT_INO", "META_POOL", "STATE", "LEADER", "LANE", "LANE_ADDR"
        );
        for (s, (_, lane, lane_addr)) in shards.iter().zip(shard_rows.iter()) {
            println!(
                "{:<8} {:<10} {:<10} {:<10} {:<12} {:<8} {:<6} {}",
                s.shard_id,
                s.parent_shard.map(|p| p.to_string()).unwrap_or_else(|| "-".to_string()),
                s.root_inode,
                s.meta_pool_id,
                format!("{:?}", s.state),
                s.leader_lfsnode.map(|id| id.to_string()).unwrap_or_else(|| "-".to_string()),
                lane.map(|l| l.to_string()).unwrap_or_else(|| "-".to_string()),
                lane_addr
            );
        }
        if !nodes.is_empty() {
            println!();
            println!("{:<8} {:<8} {:<8} {}", "NODE", "LANES", "SHARDS", "ADDR");
            for n in &nodes {
                println!(
                    "{:<8} {:<8} {:<8} {}",
                    n.node_id,
                    n.lane_addrs.len().max(1),
                    shard_counts.get(&n.node_id).copied().unwrap_or(0),
                    n.addr
                );
            }
        }
    }
    Ok(())
}

fn run_nodes(fs_client: &mut FsClient, json_out: bool) -> Result<(), CliError> {
    let nodes = fs_client.discover_nodes().map_err(|e| CliError::runtime(format!("fs nodes failed: {e}")))?;
    let shards = fs_client.list_shards().unwrap_or_default();
    let mut shard_counts: BTreeMap<u64, usize> = BTreeMap::new();
    for s in &shards {
        if let Some(id) = s.leader_lfsnode {
            *shard_counts.entry(id).or_default() += 1;
        }
    }
    let mut rows = Vec::with_capacity(nodes.len());
    for n in &nodes {
        let status = n.addr.parse::<SocketAddr>().ok().and_then(|a| fs_client.node_status(a).ok());
        let proto_ver = status.as_ref().map(|st| st.protocol_version);
        let shard_count = status
            .as_ref()
            .map(|st| st.owned_shards.len())
            .unwrap_or_else(|| shard_counts.get(&n.node_id).copied().unwrap_or(0));
        rows.push((n, proto_ver, shard_count));
    }
    if json_out {
        let payload: Vec<Value> = rows
            .iter()
            .map(|(n, proto_ver, shard_count)| json!({
                "node_id": n.node_id,
                "lanes": n.lane_addrs.len().max(1),
                "proto_ver": proto_ver,
                "shards": shard_count,
                "addr": n.addr,
                "lane_addrs": n.lane_addrs,
            }))
            .collect();
        print_json(&Value::Array(payload))?;
    } else {
        println!(
            "{:<8} {:<8} {:<10} {:<8} {:<24} {}",
            "NODE", "LANES", "PROTO_VER", "SHARDS", "ADDR", "LANE_ADDRS"
        );
        for (n, proto_ver, shard_count) in &rows {
            let pv = proto_ver.map(|v| v.to_string()).unwrap_or_else(|| "-".to_string());
            let lanes = if n.lane_addrs.is_empty() { "-".to_string() } else { n.lane_addrs.join(",") };
            println!(
                "{:<8} {:<8} {:<10} {:<8} {:<24} {}",
                n.node_id, n.lane_addrs.len().max(1), pv, shard_count, n.addr, lanes
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::process::ExitCode;

    use clap::Parser;

    use super::*;
    use crate::{Cli, Command};

    fn dummy_anchor() -> Anchor {
        Anchor { cluster_uuid: 0, peers: Vec::new(), auth_token: None, raft_token: None }
    }

    #[test]
    fn cli_parses_fs_subcommands_and_check_alias() {
        let cases: &[&[&str]] = &[
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "init", "--meta-pool", "1"],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "ls", "/dir"],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "stat", "/f"],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "mkdir", "/dir"],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "put", "/f", "--data", "hi"],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "put", "/f", "--file", "/tmp/in"],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "cat", "/f"],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "rm", "/f"],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "rmdir", "/dir"],
            &[
                "morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "settings", "/dir",
                "--pool", "2", "--rep", "ec:4:2:4096", "--write-mode", "tail", "--compression", "zstd",
            ],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "shards"],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "nodes"],
            &[
                "morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "reencode", "/f",
                "--protection", "ulrc:16:2:3:4096",
            ],
            &["morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "gc"],
        ];
        for argv in cases {
            let cli = Cli::try_parse_from(*argv).expect("parse fs subcommand");
            assert!(matches!(cli.command, Command::Fs { .. }), "expected Fs for {argv:?}");
        }

        let fsck = Cli::try_parse_from([
            "morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "fsck",
            "--gc", "--gc-grace-ms", "250", "--dry-run",
        ])
        .expect("parse fs fsck");
        assert!(matches!(
            fsck.command,
            Command::Fs { action: FsAction::Fsck { gc: true, gc_grace_ms: 250, dry_run: true } }
        ));

        let check = Cli::try_parse_from(["morze-ctl", "--anchor", "/tmp/b.json", "fs", "check", "--gc"])
            .expect("parse fs check alias");
        assert!(matches!(
            check.command,
            Command::Fs { action: FsAction::Fsck { gc: true, gc_grace_ms: 5000, dry_run: false } }
        ));
    }

    #[test]
    fn put_rejects_missing_and_conflicting_sources_with_exit_code_2() {
        let missing = run_fs_from_anchor(
            &FsAction::Put { path: "/file".into(), file: None, data: None },
            &dummy_anchor(),
            false,
        )
        .expect_err("missing --file/--data must fail");
        assert_eq!(missing.exit_code(), ExitCode::from(2));
        assert!(missing.message().contains("--file"));

        let conflict = run_fs_from_anchor(
            &FsAction::Put { path: "/file".into(), file: Some(PathBuf::from("/tmp/a")), data: Some("x".into()) },
            &dummy_anchor(),
            false,
        )
        .expect_err("conflicting --file and --data must fail");
        assert_eq!(conflict.exit_code(), ExitCode::from(2));
        assert!(conflict.message().contains("conflicting"));

        let clap_err = Cli::try_parse_from([
            "morze-ctl", "--cnode-anchor", "/tmp/a.json", "fs", "put", "/f", "--file", "/tmp/in", "--data", "hi",
        ])
        .err()
        .expect("clap must reject conflicting --file and --data");
        assert_eq!(clap_err.exit_code(), 2);
    }

    #[test]
    fn invalid_paths_and_flags_return_exit_code_2() {
        let bad_actions = vec![
            FsAction::Ls { path: "relative/path".into() },
            FsAction::Stat { path: "".into() },
            FsAction::Mkdir { path: "dir".into() },
            FsAction::Put { path: "file".into(), file: None, data: Some("x".into()) },
            FsAction::Cat { path: "file".into() },
            FsAction::Rm { path: "file".into() },
            FsAction::Rmdir { path: "dir".into() },
            FsAction::Settings { path: "dir".into(), pool: None, rep: None, write_mode: None, compression: None },
            FsAction::Settings { path: "/dir".into(), pool: None, rep: Some("rep:0:0".into()), write_mode: None, compression: None },
            FsAction::Settings { path: "/dir".into(), pool: None, rep: Some("3/9".into()), write_mode: None, compression: None },
            FsAction::Settings { path: "/dir".into(), pool: None, rep: Some("bogus".into()), write_mode: None, compression: None },
            FsAction::Settings { path: "/dir".into(), pool: None, rep: None, write_mode: Some("invalid".into()), compression: None },
            FsAction::Settings { path: "/dir".into(), pool: None, rep: None, write_mode: None, compression: Some("gzip".into()) },
            FsAction::Reencode { path: "file".into(), protection: "rep:3:2".into() },
            FsAction::Reencode { path: "/file".into(), protection: "ulrc:16:1:3".into() },
            FsAction::Reencode { path: "/file".into(), protection: "ec:0:2:4096".into() },
        ];
        for action in &bad_actions {
            let err = run_fs_from_anchor(action, &dummy_anchor(), false)
                .expect_err(&format!("expected usage error for {action:?}"));
            assert_eq!(err.exit_code(), ExitCode::from(2), "expected exit 2 for {action:?}, got {err:?}");
        }
    }

    #[test]
    fn parses_valid_fs_flags_and_formats_protection() {
        assert_eq!(parse_fs_rep("3/2").unwrap(), FsProtectionSpec::Replicate { n: 3, w: 2 });
        assert_eq!(
            parse_fs_rep("ec:5:2:4096").unwrap(),
            FsProtectionSpec::Ec { k: 5, m: 2, stripe_unit: 4096 }
        );
        assert_eq!(
            parse_fs_rep("ulrc:24:3:3").unwrap(),
            FsProtectionSpec::UniformLrc { k: 24, l: 3, g: 3, stripe_unit: 4096 }
        );
        assert_eq!(parse_target_protection("rep:3:2").unwrap(), ProtectionSpec::Replicate { n: 3, w: 2 });
        assert!(matches!(parse_write_mode("rolling").unwrap(), WriteMode::RollingAppend { .. }));
        assert!(matches!(parse_write_mode("tail").unwrap(), WriteMode::TailAppend { .. }));
        assert_eq!(parse_compression("none").unwrap(), CompressionMode::None);
        assert_eq!(parse_compression("lz4").unwrap(), CompressionMode::Lz4);
        assert_eq!(parse_compression("zstd").unwrap(), CompressionMode::Zstd);
        assert_eq!(format_fs_protection(&FsProtectionSpec::Replicate { n: 3, w: 2 }), "rep 3/2");
    }

    #[test]
    fn confirmed_gc_report_intersects_leaks_and_preserves_unsafe_issues() {
        let first = FsckReport {
            shards_checked: 1,
            inodes_checked: 2,
            issues: vec![
                FsckIssue::LeakedDataChunk { pool_id: 1, chunk_id: 10 },
                FsckIssue::LeakedDataChunk { pool_id: 1, chunk_id: 20 },
                FsckIssue::ReplayFailed { shard_id: 0, err: "down".into() },
            ],
        };
        let second = FsckReport {
            shards_checked: 1,
            inodes_checked: 2,
            issues: vec![
                FsckIssue::LeakedDataChunk { pool_id: 1, chunk_id: 20 },
                FsckIssue::LeakedDataChunk { pool_id: 1, chunk_id: 30 },
            ],
        };
        let confirmed = build_confirmed_gc_report(&first, &second);
        assert_eq!(confirmed.issues.len(), 2);
        assert!(confirmed.issues.contains(&FsckIssue::LeakedDataChunk { pool_id: 1, chunk_id: 20 }));
        assert!(confirmed.issues.contains(&FsckIssue::ReplayFailed { shard_id: 0, err: "down".into() }));
        assert_eq!(count_leaked_data_chunks(&confirmed), 1);
    }
}
