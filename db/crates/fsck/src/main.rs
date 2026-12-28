//! CLI entrypoint for `morzedb-fsck`.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morze_cnode_proto::wire::AnchorPeer;
use morzedb_fsck::{
    audit_cluster, gc_orphans_with_barrier, ChunkInventory, OutboxBarrier, SnodeChunkInventory,
};
use morzedb_dbnode::server::temp_pins_chunk_id;
use morzedb_dbnode::{
    ClusterMetaStore, RealClusterStore, ShardZero, TempPinTable, DEFAULT_TENANT_ID,
};

const MAX_TENANT_ID_LEN: usize = 128;

struct CliArgs {
    tenant_id: String,
    pool_id: u32,
    cluster_uuid: u128,
    cnode_peers: Vec<AnchorPeer>,
    node_ids: Vec<u64>,
    gc_orphans: bool,
    dry_run: bool,
    assume_outbox_caught_up: bool,
    seen_state: Option<PathBuf>,
    min_age_secs: u64,
    auth_token: Option<String>,
    json: bool,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            tenant_id: DEFAULT_TENANT_ID.to_string(),
            pool_id: 1,
            cluster_uuid: 0,
            cnode_peers: Vec::new(),
            node_ids: Vec::new(),
            gc_orphans: false,
            dry_run: false,
            assume_outbox_caught_up: false,
            seen_state: None,
            min_age_secs: 3600,
            auth_token: None,
            json: false,
        }
    }
}

fn validate_tenant_id(tenant_id: &str) -> Result<(), String> {
    if tenant_id.is_empty()
        || tenant_id.len() > MAX_TENANT_ID_LEN
        || !tenant_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(format!(
            "invalid --tenant-id '{tenant_id}': must be 1..={MAX_TENANT_ID_LEN} ASCII alphanumeric, '-', or '_' characters"
        ));
    }
    Ok(())
}

fn validate_peers(peers: &[AnchorPeer]) -> Result<(), String> {
    let mut seen_ids = BTreeSet::new();
    for peer in peers {
        if peer.id == 0 {
            return Err("invalid --cnode-peers: peer id must be > 0".to_string());
        }
        if !seen_ids.insert(peer.id) {
            return Err(format!(
                "invalid --cnode-peers: duplicate peer id {}",
                peer.id
            ));
        }
    }
    Ok(())
}

fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

fn load_cluster_temp_pins(
    store: &dyn ClusterMetaStore,
    tenant_id: &str,
    shard_zero: &ShardZero,
    extra_node_ids: &[u64],
    inventory_chunk_ids: &[u128],
) -> Result<TempPinTable, String> {
    let mut node_ids: BTreeSet<u64> = extra_node_ids.iter().copied().collect();
    for shard_id in shard_zero.all_shard_ids() {
        if let Some(rec) = shard_zero.get_shard(shard_id) {
            if rec.owner_node_id != 0 {
                node_ids.insert(rec.owner_node_id);
            }
        }
    }
    let leases = store
        .list_leases(current_unix_ms())
        .map_err(|e| format!("failed to list active host leases: {e}"))?;
    for (node_id, _, _, _) in leases {
        if node_id != 0 {
            node_ids.insert(node_id);
        }
    }
    if node_ids.is_empty() {
        node_ids.insert(1);
    }

    let mut pin_chunk_ids: BTreeSet<u128> = BTreeSet::new();
    for node_id in node_ids {
        pin_chunk_ids.insert(temp_pins_chunk_id(tenant_id, node_id));
    }
    for &cid in inventory_chunk_ids {
        if (cid >> 124) == 0x4 {
            pin_chunk_ids.insert(cid);
        }
    }

    let mut tables = Vec::new();
    for pins_chunk_id in pin_chunk_ids {
        match store.get_chunk(pins_chunk_id) {
            Ok(Some(bytes)) => {
                let table = TempPinTable::deserialize(&bytes).map_err(|e| {
                    format!("corrupt persisted temp pin table at chunk {pins_chunk_id:#x}: {e}")
                })?;
                tables.push(table);
            }
            Ok(None) => {}
            Err(e) => {
                return Err(format!(
                    "failed to load persisted temp pin table at chunk {pins_chunk_id:#x}: {e}"
                ));
            }
        }
    }

    match tables.len() {
        0 => Ok(TempPinTable::new()),
        1 => Ok(tables.pop().expect("len == 1")),
        _ => merge_temp_pin_tables(&tables),
    }
}

fn merge_temp_pin_tables(tables: &[TempPinTable]) -> Result<TempPinTable, String> {
    let mut merged: std::collections::BTreeMap<Vec<u8>, (u64, u64)> =
        std::collections::BTreeMap::new();
    for table in tables {
        let bytes = table.try_serialize()?;
        if bytes.len() < 8 || &bytes[..4] != b"MTP2" {
            return Err("unexpected temp pin table format during merge".to_string());
        }
        let count = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let mut off = 8usize;
        for _ in 0..count {
            if off + 4 > bytes.len() {
                return Err("truncated temp pin key length during merge".to_string());
            }
            let key_len = u32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()) as usize;
            off += 4;
            if off + key_len + 16 > bytes.len() {
                return Err("truncated temp pin entry during merge".to_string());
            }
            let key = bytes[off..off + key_len].to_vec();
            off += key_len;
            let expires_at_ms = u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap());
            off += 8;
            let ref_count = u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap());
            off += 8;
            merged
                .entry(key)
                .and_modify(|(exp, rc)| {
                    if expires_at_ms > *exp {
                        *exp = expires_at_ms;
                    }
                    *rc = rc.saturating_add(ref_count);
                })
                .or_insert((expires_at_ms, ref_count));
        }
    }
    let mut out = Vec::with_capacity(8 + merged.len() * 32);
    out.extend_from_slice(b"MTP2");
    out.extend_from_slice(&(merged.len() as u32).to_le_bytes());
    for (key, (expires_at_ms, ref_count)) in merged {
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        out.extend_from_slice(&key);
        out.extend_from_slice(&expires_at_ms.to_le_bytes());
        out.extend_from_slice(&ref_count.to_le_bytes());
    }
    TempPinTable::deserialize(&out)
}

fn parse_cluster_uuid(raw: &str) -> Result<u128, String> {
    let trimmed = raw.trim();
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u128::from_str_radix(hex, 16).map_err(|e| format!("invalid hex --cluster-uuid '{raw}': {e}"))
    } else {
        trimmed
            .parse::<u128>()
            .map_err(|e| format!("invalid --cluster-uuid '{raw}': {e}"))
    }
}

fn parse_peer(part: &str, fallback_id: u64) -> Result<AnchorPeer, String> {
    if let Some((id_str, addr_str)) = part.split_once('=') {
        let id = id_str
            .trim()
            .parse::<u64>()
            .map_err(|e| format!("invalid peer id in '{part}': {e}"))?;
        let addr = addr_str
            .trim()
            .parse::<SocketAddr>()
            .map_err(|e| format!("invalid peer addr in '{part}': {e}"))?;
        Ok(AnchorPeer {
            id,
            addr: addr.to_string(),
        })
    } else {
        let addr = part
            .parse::<SocketAddr>()
            .map_err(|e| format!("invalid peer '{part}': {e}"))?;
        Ok(AnchorPeer {
            id: fallback_id,
            addr: addr.to_string(),
        })
    }
}

fn parse_args() -> Result<CliArgs, String> {
    let mut cfg = CliArgs::default();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--tenant-id" => {
                cfg.tenant_id = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--tenant-id'".to_string())?;
            }
            "--pool-id" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--pool-id'".to_string())?;
                cfg.pool_id = raw
                    .parse::<u32>()
                    .map_err(|e| format!("invalid --pool-id: {e}"))?;
            }
            "--cluster-uuid" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--cluster-uuid'".to_string())?;
                cfg.cluster_uuid = parse_cluster_uuid(&raw)?;
            }
            "--cnode-peers" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--cnode-peers'".to_string())?;
                for (idx, part) in raw
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .enumerate()
                {
                    cfg.cnode_peers.push(parse_peer(part, (idx + 1) as u64)?);
                }
            }
            "--gc-orphans" => {
                cfg.gc_orphans = true;
            }
            "--dry-run" => {
                cfg.dry_run = true;
            }
            "--assume-outbox-caught-up" => {
                cfg.assume_outbox_caught_up = true;
            }
            "--auth-token" => {
                cfg.auth_token = Some(
                    args.next()
                        .ok_or_else(|| "missing value for flag '--auth-token'".to_string())?,
                );
            }
            "--node-id" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--node-id'".to_string())?;
                for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let id = part
                        .parse::<u64>()
                        .map_err(|e| format!("invalid --node-id '{part}': {e}"))?;
                    if id == 0 {
                        return Err("invalid --node-id: node id must be > 0".to_string());
                    }
                    cfg.node_ids.push(id);
                }
            }
            "--seen-state" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--seen-state'".to_string())?;
                cfg.seen_state = Some(PathBuf::from(raw));
            }
            "--min-age-secs" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for flag '--min-age-secs'".to_string())?;
                cfg.min_age_secs = raw
                    .parse::<u64>()
                    .map_err(|e| format!("invalid --min-age-secs: {e}"))?;
            }
            "--json" => {
                cfg.json = true;
            }
            "-h" | "--help" => {
                println!(
                    "usage: morzedb-fsck --cnode-peers [ID=]A,[ID=]B [--tenant-id T] [--pool-id P] [--cluster-uuid U] [--node-id ID[,ID...]] [--gc-orphans --seen-state PATH [--dry-run] [--assume-outbox-caught-up]] [--min-age-secs N] [--auth-token TOK] [--json]\n\
                     \n\
                     Options:\n\
                       --cnode-peers [ID=]A,...   Cluster anchor peer addresses (required)\n\
                       --tenant-id T              Tenant ID to audit (default: default)\n\
                       --pool-id P                Storage pool ID (default: 1)\n\
                       --cluster-uuid U           Expected cluster UUID (decimal or 0x hex)\n\
                       --node-id ID[,ID...]       Additional dbnode IDs whose temp pins to load\n\
                       --gc-orphans               Reap unreferenced orphan chunks older than --min-age-secs\n\
                       --dry-run                  Prevent any chunk deletions (report what would be reaped)\n\
                       --seen-state PATH          Persistent first-seen timestamp file for orphan GC\n\
                       --assume-outbox-caught-up  Assert all global outbox consumers are caught up\n\
                       --min-age-secs N           Minimum observed orphan age before reaping (default: 3600)\n\
                       --auth-token TOK           Auth token (prefer MORZEDB_AUTH_TOKEN env var over argv)\n\
                       --json                     Emit report as JSON\n\
                     \n\
                     Two-pass orphan GC runbook:\n\
                       Pass 1 (seed first-seen ages, no deletions):\n\
                         morzedb-fsck --cnode-peers <PEERS> --gc-orphans --dry-run --seen-state /var/lib/morzedb/fsck-seen.json\n\
                       Wait at least --min-age-secs (default 3600s), then review Pass 2 dry-run:\n\
                         morzedb-fsck --cnode-peers <PEERS> --gc-orphans --dry-run --seen-state /var/lib/morzedb/fsck-seen.json --assume-outbox-caught-up\n\
                       Reap once satisfied (remove --dry-run):\n\
                         morzedb-fsck --cnode-peers <PEERS> --gc-orphans --seen-state /var/lib/morzedb/fsck-seen.json --assume-outbox-caught-up\n\
                     \n\
                     WARNING: --assume-outbox-caught-up bypasses the global outbox barrier check.\n\
                     Only pass it after confirming every cross-shard outbox consumer has caught up;\n\
                     otherwise in-flight referenced chunks could be permanently deleted."
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown flag '{other}'")),
        }
    }
    if cfg.auth_token.is_none() {
        if let Ok(tok) = std::env::var("MORZEDB_AUTH_TOKEN") {
            if !tok.is_empty() {
                cfg.auth_token = Some(tok);
            }
        }
    }
    Ok(cfg)
}

fn main() -> ExitCode {
    let cfg = match parse_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("morzedb-fsck: {e}");
            return ExitCode::from(2);
        }
    };

    if let Err(e) = validate_tenant_id(&cfg.tenant_id) {
        eprintln!("morzedb-fsck: {e}");
        return ExitCode::from(2);
    }

    if cfg.cnode_peers.is_empty() {
        eprintln!("morzedb-fsck: --cnode-peers is required");
        return ExitCode::from(2);
    }

    if let Err(e) = validate_peers(&cfg.cnode_peers) {
        eprintln!("morzedb-fsck: {e}");
        return ExitCode::from(2);
    }

    if cfg.gc_orphans && cfg.seen_state.is_none() {
        eprintln!("morzedb-fsck: --seen-state is required when --gc-orphans is set");
        return ExitCode::from(2);
    }

    let tenant_id = cfg.tenant_id.clone();
    let store = match RealClusterStore::connect_with_auth(
        cfg.tenant_id,
        cfg.pool_id,
        cfg.cluster_uuid,
        cfg.cnode_peers,
        cfg.auth_token.clone(),
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("morzedb-fsck: failed to connect to cluster: {e}");
            return ExitCode::FAILURE;
        }
    };

    let shard_zero = match ShardZero::load_or_new(&store) {
        Ok(sz) => sz,
        Err(e) => {
            eprintln!("morzedb-fsck: failed to load shard 0: {e}");
            return ExitCode::FAILURE;
        }
    };

    let report = if cfg.gc_orphans {
        let seen_path = cfg.seen_state.expect("seen_state validated above");
        let inv = match SnodeChunkInventory::new(&store, seen_path) {
            Ok(inv) => inv,
            Err(e) => {
                eprintln!("morzedb-fsck: failed to load seen-state: {e}");
                return ExitCode::FAILURE;
            }
        };
        if let Err(e) = inv.refresh() {
            eprintln!("morzedb-fsck: failed to list pool chunks: {e}");
            return ExitCode::FAILURE;
        }
        let inventory_chunk_ids: Vec<u128> = inv
            .list_chunks_with_age()
            .into_iter()
            .map(|(cid, _)| cid)
            .collect();
        let pin_table = match load_cluster_temp_pins(
            &store,
            &tenant_id,
            &shard_zero,
            &cfg.node_ids,
            &inventory_chunk_ids,
        ) {
            Ok(t) => t,
            Err(e) => {
                eprintln!("morzedb-fsck: refusing orphan GC: {e}");
                return ExitCode::FAILURE;
            }
        };
        let barrier = OutboxBarrier::new(cfg.assume_outbox_caught_up, current_unix_ms());
        if cfg.dry_run {
            let report = audit_cluster(&store, &shard_zero, &[], Some(&inv), false, cfg.min_age_secs);
            let has_metadata_error = report.issues.iter().any(|i| {
                matches!(
                    i,
                    morzedb_fsck::FsckIssue::MissingRootMetaPointer
                        | morzedb_fsck::FsckIssue::CorruptRootMeta { .. }
                        | morzedb_fsck::FsckIssue::MissingManifestChunk { .. }
                        | morzedb_fsck::FsckIssue::CorruptManifestChunk { .. }
                        | morzedb_fsck::FsckIssue::WatermarkRegression { .. }
                )
            });
            let would_reap = if has_metadata_error || barrier.now_ms == u64::MAX {
                0usize
            } else {
                report
                    .issues
                    .iter()
                    .filter(|i| match i {
                        morzedb_fsck::FsckIssue::OrphanChunk { chunk_id, age_secs } => {
                            *age_secs >= cfg.min_age_secs
                                && pin_table.can_gc_target(
                                    &chunk_id.to_le_bytes(),
                                    shard_zero.shared_ref_count(*chunk_id),
                                    barrier.now_ms,
                                    barrier.global_outbox_caught_up,
                                )
                        }
                        _ => false,
                    })
                    .count()
            };
            if cfg.json {
                match serde_json::to_value(&report) {
                    Ok(mut val) => {
                        if let Some(obj) = val.as_object_mut() {
                            obj.insert("dry_run".to_string(), serde_json::Value::Bool(true));
                            obj.insert(
                                "would_reap".to_string(),
                                serde_json::Value::Number((would_reap as u64).into()),
                            );
                        }
                        match serde_json::to_string_pretty(&val) {
                            Ok(text) => println!("{text}"),
                            Err(e) => {
                                eprintln!("morzedb-fsck: failed to serialize report: {e}");
                                return ExitCode::FAILURE;
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("morzedb-fsck: failed to serialize report: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            } else {
                println!(
                    "checked_shards={} checked_ssts={} reaped_orphans=0 would_reap={} dry_run=true issues={}",
                    report.checked_shards,
                    report.checked_ssts,
                    would_reap,
                    report.issues.len()
                );
                for issue in &report.issues {
                    println!("  - {issue}");
                }
            }
            return if report.is_clean() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            };
        }
        gc_orphans_with_barrier(
            &store,
            &shard_zero,
            &[],
            &inv,
            &pin_table,
            &barrier,
            cfg.min_age_secs,
        )
    } else {
        audit_cluster(&store, &shard_zero, &[], None, false, cfg.min_age_secs)
    };

    if cfg.json {
        match serde_json::to_string_pretty(&report) {
            Ok(text) => println!("{text}"),
            Err(e) => {
                eprintln!("morzedb-fsck: failed to serialize report: {e}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        println!(
            "checked_shards={} checked_ssts={} reaped_orphans={} issues={}",
            report.checked_shards,
            report.checked_ssts,
            report.reaped_orphans,
            report.issues.len()
        );
        for issue in &report.issues {
            println!("  - {issue}");
        }
    }

    if report.is_clean() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
