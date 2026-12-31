//! KV store and lease command handlers for `morze-ctl`.

use cnode::kv::KvOp;
use cnode::CnodeCommand;
use morze_cnode_client::CnodeClient;

use crate::format::now_ms;
use crate::{CliError, KvAction, LeaseAction};

fn format_value(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.to_string(),
        Err(_) => {
            let mut out = String::with_capacity(bytes.len() * 2 + 2);
            out.push_str("0x");
            for b in bytes {
                use std::fmt::Write as _;
                let _ = write!(&mut out, "{b:02x}");
            }
            out
        }
    }
}

pub(crate) fn handle_kv(
    client: &mut CnodeClient,
    action: &KvAction,
    json: bool,
) -> Result<(), CliError> {
    match action {
        KvAction::Get { key } => {
            let entry = client
                .kv_get(key)
                .map_err(|e| CliError::runtime(format!("kv get failed: {e}")))?;
            if json {
                let payload = match entry {
                    Some(e) => serde_json::json!({
                        "key": key,
                        "found": true,
                        "version": e.version,
                        "lease_key": e.lease_key,
                        "value": format_value(&e.value),
                        "bytes": e.value.len(),
                    }),
                    None => serde_json::json!({
                        "key": key,
                        "found": false,
                    }),
                };
                println!(
                    "{}",
                    serde_json::to_string_pretty(&payload)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                );
            } else if let Some(e) = entry {
                println!("key:       {key}");
                println!("version:   {}", e.version);
                if let Some(lk) = e.lease_key {
                    println!("lease_key: {lk}");
                }
                println!("value:     {}", format_value(&e.value));
            } else {
                println!("(not found)");
            }
        }
        KvAction::Put {
            key,
            value,
            file,
            lease_key,
        } => {
            let bytes = match (value, file) {
                (Some(v), None) => v.as_bytes().to_vec(),
                (None, Some(path)) => std::fs::read(path).map_err(|e| {
                    CliError::runtime(format!("failed to read '{}': {e}", path.display()))
                })?,
                _ => {
                    return Err(CliError::usage(
                        "provide either a value argument or --file <path> for `kv put`",
                    ));
                }
            };
            let epoch = client
                .propose(&CnodeCommand::KvTxn {
                    compares: Vec::new(),
                    ops: vec![KvOp::Put {
                        key: key.clone(),
                        value: bytes,
                        lease_key: lease_key.clone(),
                    }],
                    now_ms: 0,
                })
                .map_err(|e| CliError::runtime(format!("kv put failed: {e}")))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "key": key,
                        "ok": true,
                        "map_epoch": epoch,
                    })
                );
            } else {
                println!("put {key} (epoch {epoch})");
            }
        }
        KvAction::Delete { key } => {
            let epoch = client
                .propose(&CnodeCommand::KvTxn {
                    compares: Vec::new(),
                    ops: vec![KvOp::Delete { key: key.clone() }],
                    now_ms: 0,
                })
                .map_err(|e| CliError::runtime(format!("kv delete failed: {e}")))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "key": key,
                        "deleted": true,
                        "map_epoch": epoch,
                    })
                );
            } else {
                println!("deleted {key} (epoch {epoch})");
            }
        }
        KvAction::List { prefix } => {
            let entries = client
                .kv_list(prefix)
                .map_err(|e| CliError::runtime(format!("kv list failed: {e}")))?;
            if json {
                let items: Vec<_> = entries
                    .iter()
                    .map(|(k, e)| {
                        serde_json::json!({
                            "key": k,
                            "version": e.version,
                            "lease_key": e.lease_key,
                            "value": format_value(&e.value),
                            "bytes": e.value.len(),
                        })
                    })
                    .collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&items)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                );
            } else {
                println!("{:<32} {:<8} {:<16} VALUE", "KEY", "VERSION", "LEASE");
                for (k, e) in entries {
                    println!(
                        "{:<32} {:<8} {:<16} {}",
                        k,
                        e.version,
                        e.lease_key.as_deref().unwrap_or("-"),
                        format_value(&e.value)
                    );
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn handle_lease(
    client: &mut CnodeClient,
    action: &LeaseAction,
    json: bool,
) -> Result<(), CliError> {
    match action {
        LeaseAction::Get { key } => {
            let rec = client
                .lease_get(key)
                .map_err(|e| CliError::runtime(format!("lease get failed: {e}")))?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&rec)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                );
            } else if let Some(r) = rec {
                let owner = r
                    .owner
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| "-".to_string());
                println!("key:            {}", r.key);
                println!("owner:          {owner}");
                println!("lease_epoch:    {}", r.lease_epoch);
                println!("lease_until_ms: {}", r.lease_until_ms);
            } else {
                println!("(not found)");
            }
        }
        LeaseAction::Acquire {
            key,
            owner,
            ttl_ms,
        } => {
            if *ttl_ms == 0 {
                return Err(CliError::usage("--ttl-ms must be greater than 0"));
            }
            let now = now_ms();
            let lease_until_ms = now.saturating_add(*ttl_ms);
            let epoch = client
                .propose(&CnodeCommand::AcquireLease {
                    key: key.clone(),
                    owner: *owner,
                    lease_until_ms,
                    now_ms: now,
                    ttl_ms: *ttl_ms,
                })
                .map_err(|e| CliError::runtime(format!("lease acquire failed: {e}")))?;
            let rec = client
                .lease_get(key)
                .map_err(|e| CliError::runtime(format!("lease get after acquire failed: {e}")))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "key": key,
                        "owner": owner,
                        "lease_until_ms": lease_until_ms,
                        "map_epoch": epoch,
                        "record": rec,
                    })
                );
            } else if let Some(r) = rec {
                println!(
                    "acquired lease {key} owner={owner} lease_epoch={} until_ms={}",
                    r.lease_epoch, r.lease_until_ms
                );
            } else {
                println!("acquired lease {key} owner={owner} until_ms={lease_until_ms}");
            }
        }
        LeaseAction::Release {
            key,
            owner,
            lease_epoch,
        } => {
            let epoch = client
                .release_lease(key.clone(), *owner, *lease_epoch)
                .map_err(|e| CliError::runtime(format!("lease release failed: {e}")))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "key": key,
                        "owner": owner,
                        "lease_epoch": lease_epoch,
                        "released": true,
                        "map_epoch": epoch,
                    })
                );
            } else {
                println!("released lease {key} owner={owner} lease_epoch={lease_epoch}");
            }
        }
        LeaseAction::List { prefix } => {
            let records = client
                .lease_list(prefix)
                .map_err(|e| CliError::runtime(format!("lease list failed: {e}")))?;
            if json {
                let items: Vec<_> = records.values().collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&items)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                );
            } else {
                println!(
                    "{:<32} {:<10} {:<12} UNTIL_MS",
                    "KEY", "OWNER", "EPOCH"
                );
                for r in records.values() {
                    let owner = r
                        .owner
                        .map(|id| id.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    println!(
                        "{:<32} {:<10} {:<12} {}",
                        r.key, owner, r.lease_epoch, r.lease_until_ms
                    );
                }
            }
        }
    }
    Ok(())
}
