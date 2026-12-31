//! Cluster, node, device, pool, placement, and conf-change handlers for `morze-ctl`.

use cnode::wire::{Anchor, ConfChangeReq};
use cnode::{
    place_chunk, CnodeCommand, DomainConstraint, PoolPolicy, ProtectionSpec,
};
use morze_placement::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_snode_client::SnodeClient;

use crate::format::{
    format_bytes, format_device_state, format_endpoint, format_node_state, format_protection,
    parse_device_state, parse_endpoint, parse_node_state, parse_protection,
};
use crate::{ConfChangeAction, DeviceAction, NodeAction, PoolAction};

pub(crate) fn handle_status(client: &mut CnodeClient, json: bool) -> Result<(), String> {
    let status = client.status().map_err(|e| format!("status failed: {e}"))?;
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?
        );
    } else {
        println!("leader:    {}", status.leader_id);
        println!("role:      {}", status.role);
        println!("term:      {}", status.term);
        println!("map_epoch: {}", status.map_epoch);
        println!("nodes:     {}", status.nodes);
        println!("pools:     {}", status.pools);
    }
    Ok(())
}

pub(crate) fn handle_map(client: &mut CnodeClient, json: bool) -> Result<(), String> {
    let map = client
        .get_map(0)
        .map_err(|e| format!("get_map failed: {e}"))?;
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&map).map_err(|e| e.to_string())?
        );
    } else {
        println!("cluster_uuid: {}", map.cluster_uuid);
        println!("map_epoch:    {}", map.map_epoch);
        println!("nodes:        {}", map.nodes.len());
        println!("pools:        {}", map.pools.len());
        println!("overrides:    {}", map.acting_overrides.len());
        for pool in map.pools.values() {
            println!(
                "  pool {} '{}' pg_count={} domain={} protection={}",
                pool.pool_id,
                pool.name,
                pool.pg_count,
                pool.policy.failure_domain_level,
                format_protection(&pool.policy.default_protection)
            );
        }
        for node in map.nodes.values() {
            let domain = node
                .failure_domain
                .0
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(",");
            println!(
                "  node {} {} state={} devices={} domain={}",
                node.node_id,
                node.addr,
                format_node_state(node.state),
                node.devices.len(),
                domain
            );
            for dev in node.devices.values() {
                println!(
                    "    dev {} port={} class={:?} shards={} lanes={} used={} cap={} state={}",
                    dev.device_id,
                    dev.udp_port,
                    dev.caps.device_class,
                    dev.shard_count,
                    dev.caps.lanes,
                    format_bytes(dev.used_bytes),
                    format_bytes(dev.capacity_bytes),
                    format_device_state(dev.state)
                );
            }
        }
    }
    Ok(())
}

pub(crate) fn handle_node(
    client: &mut CnodeClient,
    action: &NodeAction,
    json: bool,
) -> Result<(), String> {
    match action {
        NodeAction::List => {
            let map = client
                .get_map(0)
                .map_err(|e| format!("get_map failed: {e}"))?;
            if json {
                let nodes: Vec<_> = map.nodes.values().collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&nodes).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "{:<10} {:<24} {:<10} {:<8} DOMAIN",
                    "NODE_ID", "ADDR", "STATE", "DEVICES"
                );
                for node in map.nodes.values() {
                    let domain = node
                        .failure_domain
                        .0
                        .iter()
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect::<Vec<_>>()
                        .join(",");
                    println!(
                        "{:<10} {:<24} {:<10} {:<8} {}",
                        node.node_id,
                        node.addr,
                        format_node_state(node.state),
                        node.devices.len(),
                        domain
                    );
                }
            }
        }
        NodeAction::SetState { id, state } => {
            let parsed = parse_node_state(state)?;
            let epoch = client
                .set_node_state(*id, parsed)
                .map_err(|e| format!("set_node_state failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "node_id": id,
                        "state": format_node_state(parsed),
                        "map_epoch": epoch,
                    })
                );
            } else {
                println!(
                    "node {id} set to {} (epoch {epoch})",
                    format_node_state(parsed)
                );
            }
        }
    }
    Ok(())
}

pub(crate) fn handle_device(
    client: &mut CnodeClient,
    action: &DeviceAction,
    json: bool,
) -> Result<(), String> {
    match action {
        DeviceAction::SetState {
            node,
            device,
            state,
        } => {
            let parsed = parse_device_state(state)?;
            let epoch = client
                .set_device_state(*node, *device, parsed)
                .map_err(|e| format!("set_device_state failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "node_id": node,
                        "device_id": device,
                        "state": format_device_state(parsed),
                        "map_epoch": epoch,
                    })
                );
            } else {
                println!(
                    "node {node} device {device} set to {} (epoch {epoch})",
                    format_device_state(parsed)
                );
            }
        }
    }
    Ok(())
}

pub(crate) fn handle_pool(
    client: &mut CnodeClient,
    anchor: &Anchor,
    action: &PoolAction,
    json: bool,
) -> Result<(), String> {
    match action {
        PoolAction::Create {
            id,
            name,
            pg_count,
            domain,
            rep,
            allowed,
            domain_constraints,
            is_meta,
        } => {
            let default_protection = match rep {
                Some(ref spec) => parse_protection(spec)?,
                None => ProtectionSpec::Replicate { n: 3, w: 2 },
            };
            let mut allowed_protections = Vec::new();
            for raw in allowed {
                let s = raw.trim();
                if s.is_empty() {
                    continue;
                }
                let p = parse_protection(s)?;
                if !allowed_protections.contains(&p) {
                    allowed_protections.push(p);
                }
            }
            if !allowed_protections.contains(&default_protection) {
                allowed_protections.insert(0, default_protection);
            }
            let mut parsed_constraints = Vec::with_capacity(domain_constraints.len());
            for c_str in domain_constraints {
                let c = DomainConstraint::parse(c_str)
                    .map_err(|e| format!("invalid --domain-constraint '{c_str}': {e}"))?;
                parsed_constraints.push(c);
            }
            let policy = PoolPolicy {
                device_class: None,
                failure_domain_level: domain.clone(),
                flush_policy: FlushPolicy::Fsync,
                default_protection,
                allowed_protections,
                max_bytes: None,
                domain_constraints: parsed_constraints,
                is_meta: *is_meta,
            };
            let epoch = client
                .create_pool(*id, name.clone(), policy, *pg_count)
                .map_err(|e| format!("create_pool failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "pool_id": id,
                        "name": name,
                        "pg_count": pg_count,
                        "domain": domain,
                        "protection": format_protection(&default_protection),
                        "map_epoch": epoch,
                    })
                );
            } else {
                println!(
                    "created pool {id} '{name}' ({}, epoch {epoch})",
                    format_protection(&default_protection)
                );
            }
        }
        PoolAction::List => {
            let map = client
                .get_map(0)
                .map_err(|e| format!("get_map failed: {e}"))?;
            if json {
                let pools: Vec<_> = map.pools.values().collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&pools).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "{:<8} {:<20} {:<10} {:<12} PROTECTION",
                    "POOL_ID", "NAME", "PG_COUNT", "DOMAIN"
                );
                for pool in map.pools.values() {
                    println!(
                        "{:<8} {:<20} {:<10} {:<12} {}",
                        pool.pool_id,
                        pool.name,
                        pool.pg_count,
                        pool.policy.failure_domain_level,
                        format_protection(&pool.policy.default_protection)
                    );
                }
            }
        }
        PoolAction::OverridePg {
            pool,
            pg,
            devices,
        } => {
            if devices.is_empty() {
                return Err("at least one device ID must be specified".to_string());
            }
            let epoch = client
                .set_acting_override(*pool, *pg, devices.clone())
                .map_err(|e| format!("override-pg failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "pool_id": pool,
                        "pg_id": pg,
                        "devices": devices,
                        "map_epoch": epoch,
                    })
                );
            } else {
                println!(
                    "set acting override for pool {pool} pg {pg} -> {devices:?} (epoch {epoch})"
                );
            }
        }
        PoolAction::ClearOverride { pool, pg } => {
            let epoch = client
                .propose(&CnodeCommand::ClearActingOverride {
                    pool_id: *pool,
                    pg_id: *pg,
                })
                .map_err(|e| format!("clear-override failed: {e}"))?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "pool_id": pool,
                        "pg_id": pg,
                        "cleared": true,
                        "map_epoch": epoch,
                    })
                );
            } else {
                println!("cleared acting override for pool {pool} pg {pg} (epoch {epoch})");
            }
        }
        PoolAction::Chunks { pool, node, limit } => {
            let map = client
                .get_map(0)
                .map_err(|e| format!("get_map failed: {e}"))?;
            let mut snode_client = SnodeClient::from_map(anchor, map.clone())
                .map_err(|e| format!("failed to init snode client: {e}"))?;
            let mut results = Vec::new();
            for n in map.nodes.values() {
                if let Some(filter) = node {
                    if n.node_id != *filter {
                        continue;
                    }
                }
                for dev in n.devices.values() {
                    let addr = parse_endpoint(&n.addr, dev.udp_port)?;
                    let chunks = snode_client
                        .list_pool_chunks(addr, *pool, 0, *limit)
                        .map_err(|e| {
                            format!(
                                "list_pool_chunks failed on node {} dev {} ({addr}): {e}",
                                n.node_id, dev.device_id
                            )
                        })?;
                    results.push((n.node_id, dev.device_id, chunks));
                }
            }
            if json {
                let items: Vec<_> = results
                    .iter()
                    .map(|(nid, did, chunks)| {
                        let ids: Vec<String> = chunks.iter().map(ToString::to_string).collect();
                        serde_json::json!({
                            "node_id": nid,
                            "device_id": did,
                            "chunks": ids,
                        })
                    })
                    .collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&items).map_err(|e| e.to_string())?
                );
            } else {
                for (nid, did, chunks) in results {
                    println!("node {nid} device {did} ({} chunks):", chunks.len());
                    for cid in chunks {
                        println!("  {cid}");
                    }
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn handle_place(
    client: &mut CnodeClient,
    pool: u32,
    chunk: u128,
    rep: Option<&str>,
    json: bool,
) -> Result<(), String> {
    let map = client
        .get_map(0)
        .map_err(|e| format!("get_map failed: {e}"))?;
    let protection = match rep {
        Some(spec) => parse_protection(spec)?,
        None => map
            .pools
            .get(&pool)
            .ok_or_else(|| format!("pool {pool} not found"))?
            .policy
            .default_protection,
    };
    let targets =
        place_chunk(&map, pool, chunk, &protection).map_err(|e| format!("placement failed: {e}"))?;
    if json {
        let out: Vec<_> = targets
            .iter()
            .enumerate()
            .map(|(idx, t)| {
                serde_json::json!({
                    "index": idx,
                    "node_id": t.node_id,
                    "device_id": t.device_id,
                    "addr": t.addr,
                    "udp_port": t.udp_port,
                    "shard": t.shard,
                    "lane": t.lane,
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "{:<4} {:<8} {:<10} {:<24} {:<6} LANE",
            "IDX", "NODE", "DEVICE", "ENDPOINT", "SHARD"
        );
        for (idx, t) in targets.iter().enumerate() {
            println!(
                "{:<4} {:<8} {:<10} {:<24} {:<6} {}",
                idx,
                t.node_id,
                t.device_id,
                format_endpoint(&t.addr, t.udp_port),
                t.shard,
                t.lane
            );
        }
    }
    Ok(())
}

pub(crate) fn handle_conf_change(
    client: &mut CnodeClient,
    action: &ConfChangeAction,
    json: bool,
) -> Result<(), String> {
    let req = match action {
        ConfChangeAction::AddVoter { id, addr } => ConfChangeReq::AddVoter {
            id: *id,
            addr: addr.clone(),
        },
        ConfChangeAction::RemoveVoter { id } => ConfChangeReq::RemoveVoter { id: *id },
    };
    let reply = client
        .conf_change(&req)
        .map_err(|e| format!("conf-change failed: {e}"))?;
    let reply_str = String::from_utf8_lossy(&reply).to_string();
    if json {
        println!(
            "{}",
            serde_json::json!({
                "ok": true,
                "request": req,
                "reply": reply_str,
            })
        );
    } else {
        match req {
            ConfChangeReq::AddVoter { id, addr } => {
                println!("added voter {id} ({addr})");
            }
            ConfChangeReq::RemoveVoter { id } => {
                println!("removed voter {id}");
            }
        }
        if !reply_str.is_empty() {
            println!("reply: {reply_str}");
        }
    }
    Ok(())
}
