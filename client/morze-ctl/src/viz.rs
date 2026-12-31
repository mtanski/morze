//! ASCII failure-domain and PG placement visualizer for `morze-ctl`.

use std::collections::BTreeMap;

use cnode::{
    chunk_pg, ClusterMap, DeviceState, DomainConstraint, DriveCaps, FailureDomain, NodeRecord,
    NodeState, ProtectionSpec,
};
use morze_placement::DeviceClass;
use morze_placement::{audit_placement, rank_candidates, PlacementCandidate};

use crate::format::{format_bytes, format_device_state, format_node_state, format_protection, parse_protection};
use crate::VizArgs;

fn ascii_bar(value: f64, max_value: f64, width: usize) -> String {
    if max_value <= 0.0 || value <= 0.0 {
        return String::new();
    }
    let filled = ((value / max_value) * width as f64).round() as usize;
    "#".repeat(filled.min(width))
}

fn build_synthetic_map(args: &VizArgs) -> ClusterMap {
    let mut map = ClusterMap::new(0x5140_5140);
    let racks = args.racks.max(1);
    let nodes_per_rack = args.nodes_per_rack.max(1);
    let drives_per_node = args.drives_per_node.max(1);
    let sizes: &[f64] = if args.drive_sizes_tb.is_empty() {
        &[15.36]
    } else {
        &args.drive_sizes_tb
    };

    let mut node_id = 1u64;
    let mut dev_id = 1u64;
    for rack in 0..racks {
        for n in 0..nodes_per_rack {
            let mut devices = BTreeMap::new();
            for d in 0..drives_per_node {
                let tb = sizes[((dev_id - 1) as usize) % sizes.len()].max(0.1);
                let cap_bytes = (tb * 1e12) as u64;
                devices.insert(
                    dev_id,
                    cnode::DeviceRecord {
                        device_id: dev_id,
                        udp_port: 9000 + d as u16,
                        caps: DriveCaps {
                            device_class: DeviceClass::Nvme,
                            alloc_unit_bytes: 16 * 1024 * 1024,
                            lanes: 4,
                        },
                        shard_count: 64,
                        capacity_bytes: cap_bytes,
                        used_bytes: 0,
                        state: DeviceState::In,
                        rdma: None,
                    },
                );
                dev_id += 1;
            }
            map.nodes.insert(
                node_id,
                NodeRecord {
                    node_id,
                    addr: format!("10.0.{}.{}", rack + 1, n + 1),
                    failure_domain: FailureDomain(vec![
                        ("rack".to_string(), format!("rack-{rack:02}")),
                        ("host".to_string(), format!("node-{node_id:04}")),
                    ]),
                    state: NodeState::Up,
                    lease_until_ms: 60_000,
                    down_since_ms: None,
                    devices,
                },
            );
            node_id += 1;
        }
    }
    map
}

fn collect_candidates(map: &ClusterMap) -> Vec<PlacementCandidate> {
    let mut out = Vec::new();
    for node in map.nodes.values() {
        if node.state == NodeState::Down {
            continue;
        }
        for dev in node.devices.values() {
            if dev.state == DeviceState::Out {
                continue;
            }
            out.push(PlacementCandidate {
                id: dev.device_id,
                weight: dev.capacity_bytes.max(1) as f64,
                domains: node.failure_domain.0.clone(),
                fallback_domain: format!("node-{}", node.node_id),
            });
        }
    }
    out
}

fn simulate_pgs(
    map: &ClusterMap,
    need: usize,
    samples: usize,
    pg_count: u64,
    constraints: &[DomainConstraint],
) -> (Vec<usize>, usize, f64) {
    let candidates = collect_candidates(map);
    let mut counts = vec![0usize; candidates.len()];
    if candidates.is_empty() || need == 0 || samples == 0 {
        return (counts, 0, 0.0);
    }

    let mut seen_pgs = std::collections::BTreeSet::new();
    let mut violations = 0usize;

    for i in 0..samples {
        let pg = chunk_pg(i as u128 + 1, pg_count.max(1));
        let picked = rank_candidates(pg, map.cluster_uuid as u64, &candidates, constraints, None, Some(need));
        if seen_pgs.insert(pg) {
            let audit = audit_placement(&candidates, &picked, constraints);
            violations += audit
                .dimensions
                .iter()
                .map(|d| d.violations)
                .sum::<usize>();
        }
        for &idx in &picked {
            counts[idx] += 1;
        }
    }

    let total_w: f64 = candidates.iter().map(|c| c.weight).sum();
    let total_h: f64 = counts.iter().map(|&c| c as f64).sum();
    let ratios: Vec<f64> = candidates
        .iter()
        .zip(counts.iter())
        .filter_map(|(c, &h)| {
            let expected = total_h * (c.weight / total_w.max(1.0));
            if expected > 0.0 {
                Some(h as f64 / expected)
            } else {
                None
            }
        })
        .collect();
    let cv_pct = if ratios.is_empty() {
        0.0
    } else {
        let mean = ratios.iter().sum::<f64>() / ratios.len() as f64;
        let var = ratios
            .iter()
            .map(|r| (r - mean) * (r - mean))
            .sum::<f64>()
            / ratios.len() as f64;
        if mean > 0.0 {
            (var.sqrt() / mean) * 100.0
        } else {
            0.0
        }
    };

    (counts, violations, cv_pct)
}

pub(crate) fn run_viz(
    live_map: Option<&ClusterMap>,
    args: &VizArgs,
    json: bool,
) -> Result<(), String> {
    let owned_map;
    let (map, source) = match live_map {
        Some(m) => (m, "live"),
        None => {
            owned_map = build_synthetic_map(args);
            (&owned_map, "synthetic")
        }
    };

    let protection = parse_protection(&args.rep)?;
    let need = match protection {
        ProtectionSpec::Replicate { n, .. } => n as usize,
        _ => return Err("only replication specs are supported for viz".to_string()),
    };
    let mut constraints = Vec::with_capacity(args.domain_constraints.len());
    for raw in &args.domain_constraints {
        constraints.push(
            DomainConstraint::parse(raw)
                .map_err(|e| format!("invalid --domain-constraint '{raw}': {e}"))?,
        );
    }

    let mut by_rack: BTreeMap<String, Vec<&NodeRecord>> = BTreeMap::new();
    let mut total_drives = 0usize;
    let mut total_bytes = 0u64;
    for node in map.nodes.values() {
        let rack = node
            .failure_domain
            .domain_at("rack")
            .unwrap_or("rack-default")
            .to_string();
        by_rack.entry(rack).or_default().push(node);
        for dev in node.devices.values() {
            total_drives += 1;
            total_bytes = total_bytes.saturating_add(dev.capacity_bytes);
        }
    }

    let candidates = collect_candidates(map);
    let (counts, violations, cv_pct) =
        simulate_pgs(map, need, args.samples, args.pg_count, &constraints);

    if json {
        println!(
            "{}",
            serde_json::json!({
                "source": source,
                "racks": by_rack.len(),
                "nodes": map.nodes.len(),
                "drives": total_drives,
                "total_capacity_bytes": total_bytes,
                "protection": format_protection(&protection),
                "pg_count": args.pg_count,
                "samples": args.samples,
                "constraint_violations": violations,
                "drive_weight_cv_pct": cv_pct,
            })
        );
        return Ok(());
    }

    println!(
        "Topology ({source}): {} racks, {} nodes, {} drives ({})",
        by_rack.len(),
        map.nodes.len(),
        total_drives,
        format_bytes(total_bytes)
    );
    let max_shown = if args.max_racks_shown == 0 {
        usize::MAX
    } else {
        args.max_racks_shown
    };
    for (idx, (rack, nodes)) in by_rack.iter().enumerate() {
        if idx >= max_shown {
            println!("  ... ({} more racks hidden)", by_rack.len() - max_shown);
            break;
        }
        println!("  [{rack}] ({} nodes)", nodes.len());
        for node in nodes {
            println!(
                "    node {} ({}, {})",
                node.node_id,
                node.addr,
                format_node_state(node.state)
            );
            for dev in node.devices.values() {
                println!(
                    "      d{} {} {}",
                    dev.device_id,
                    format_bytes(dev.capacity_bytes),
                    format_device_state(dev.state)
                );
            }
        }
    }

    println!();
    println!(
        "PG Placement ({}, pg_count={}, samples={}): violations={}, cv={:.2}%",
        format_protection(&protection),
        args.pg_count,
        args.samples,
        violations,
        cv_pct
    );
    let max_hit = counts.iter().copied().max().unwrap_or(1) as f64;
    let total_w: f64 = candidates.iter().map(|c| c.weight).sum();
    let total_h: f64 = counts.iter().map(|&c| c as f64).sum();
    for (c, &hit) in candidates.iter().zip(counts.iter()).take(12) {
        let exp = total_h * (c.weight / total_w.max(1.0));
        let ratio = if exp > 0.0 { hit as f64 / exp } else { 0.0 };
        println!(
            "  d{:<4} {:>6} hits (ideal {:>6.1}, {:>5.2}x) |{}",
            c.id,
            hit,
            exp,
            ratio,
            ascii_bar(hit as f64, max_hit, 24)
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn viz_synthetic_map_respects_rack_constraint() {
        let args = VizArgs {
            racks: 16,
            nodes_per_rack: 2,
            drives_per_node: 2,
            drive_sizes_tb: vec![15.36, 30.72, 61.44],
            max_racks_shown: 4,
            rep: "rep:3:2".to_string(),
            samples: 1024,
            pg_count: 512,
            domain_constraints: vec!["rack:1".to_string()],
        };
        let map = build_synthetic_map(&args);
        let c = DomainConstraint::parse("rack:1").unwrap();
        let (_counts, violations, cv_pct) = simulate_pgs(&map, 3, args.samples, args.pg_count, &[c]);
        assert_eq!(violations, 0);
        assert!(cv_pct < 35.0, "unexpectedly skewed CV: {cv_pct}");
    }
}
