//! Topology visualization and overlapping placement simulation for `morze-ctl`.

use std::collections::BTreeMap;

use cnode::map::{
    ClusterMap, DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState,
};
use cnode::{chunk_pg, ChunkIdAllocator, ChunkKind, DomainConstraint};
use diskio::DeviceClass;
use morze_ec::CalcScheme;
use morze_placement::{audit_placement, rank_candidates, GroupAntiAffinity, PlacementCandidate};

use crate::{PlaceSimArgs, SyntheticTopoArgs};

fn ascii_bar(value: f64, max_value: f64, width: usize) -> String {
    if max_value <= 0.0 || value <= 0.0 {
        return String::new();
    }
    let filled = ((value / max_value) * width as f64).round() as usize;
    "#".repeat(filled.min(width))
}

pub(crate) fn build_synthetic_map(args: &SyntheticTopoArgs) -> ClusterMap {
    let mut map = ClusterMap::new(0x5140_5140);
    let racks = args.racks.max(1);
    let nodes_per_rack = args.nodes_per_rack.max(1);
    let drives_per_node = args.drives_per_node.max(1);
    let power_doms = args.power_domains.max(1);
    let cool_doms = args.cooling_domains.max(1);
    let fw_doms = args.fw_cohorts.max(1);
    let sizes: &[f64] = if args.drive_sizes_tb.is_empty() {
        &[15.36]
    } else {
        &args.drive_sizes_tb
    };

    let mut node_id = 1u64;
    let mut dev_id = 1u64;
    for rack in 0..racks {
        for n in 0..nodes_per_rack {
            let p_idx = (rack + n) % power_doms;
            let c_idx = (rack / 2 + n) % cool_doms;
            let f_idx = (rack + n * 2) % fw_doms;
            let mut devices = BTreeMap::new();
            for d in 0..drives_per_node {
                let tb = sizes[((dev_id - 1) as usize) % sizes.len()].max(0.1);
                let cap_bytes = (tb * 1e12) as u64;
                devices.insert(
                    dev_id,
                    DeviceRecord {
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
                        ("power".to_string(), format!("pdu-{p_idx:02}")),
                        ("cooling".to_string(), format!("crah-{c_idx:02}")),
                        ("fw".to_string(), format!("fw-{f_idx:02}")),
                        ("host".to_string(), format!("node-{node_id:04}")),
                    ]),
                    state: NodeState::Up,
                    lease_until_ms: 60_000,
                    devices,
                },
            );
            node_id += 1;
        }
    }
    map
}

pub(crate) fn run_topo_viz(
    live_map: Option<&ClusterMap>,
    args: &SyntheticTopoArgs,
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

    let mut total_drives = 0usize;
    let mut total_bytes = 0u128;
    let mut by_rack: BTreeMap<String, Vec<&NodeRecord>> = BTreeMap::new();
    let mut dims: BTreeMap<String, BTreeMap<String, (usize, u128)>> = BTreeMap::new();

    for node in map.nodes.values() {
        let rack = node
            .failure_domain
            .domain_at("rack")
            .unwrap_or("rack-default")
            .to_string();
        by_rack.entry(rack).or_default().push(node);
        for dev in node.devices.values() {
            total_drives += 1;
            total_bytes += dev.capacity_bytes as u128;
            for (k, v) in &node.failure_domain.0 {
                if k == "host" {
                    continue;
                }
                let entry = dims
                    .entry(k.clone())
                    .or_default()
                    .entry(v.clone())
                    .or_insert((0, 0));
                entry.0 += 1;
                entry.1 += dev.capacity_bytes as u128;
            }
        }
    }

    let total_tb = total_bytes as f64 / 1e12;
    if json {
        let dim_json: serde_json::Value = dims
            .iter()
            .map(|(dim, vals)| {
                let buckets: serde_json::Map<String, serde_json::Value> = vals
                    .iter()
                    .map(|(v, (d, b))| {
                        (
                            v.clone(),
                            serde_json::json!({
                                "drives": d,
                                "capacity_tb": (*b as f64) / 1e12,
                            }),
                        )
                    })
                    .collect();
                (dim.clone(), serde_json::Value::Object(buckets))
            })
            .collect::<serde_json::Map<_, _>>()
            .into();
        println!(
            "{}",
            serde_json::json!({
                "source": source,
                "nodes": map.nodes.len(),
                "racks": by_rack.len(),
                "drives": total_drives,
                "capacity_tb": total_tb,
                "dimensions": dim_json,
            })
        );
        return Ok(());
    }

    println!(
        "Topology ({source}): {} nodes, {} racks, {} drives, {:.2} TB total",
        map.nodes.len(),
        by_rack.len(),
        total_drives,
        total_tb
    );
    println!();
    println!("Hierarchy (rack -> node -> drives):");
    let rack_limit = if args.max_racks_shown == 0 {
        by_rack.len()
    } else {
        args.max_racks_shown.min(by_rack.len())
    };
    for (rack, nodes) in by_rack.iter().take(rack_limit) {
        let rack_tb: f64 = nodes
            .iter()
            .flat_map(|n| n.devices.values())
            .map(|d| d.capacity_bytes as f64)
            .sum::<f64>()
            / 1e12;
        println!("  [{rack}] ({} nodes, {:.1} TB)", nodes.len(), rack_tb);
        for node in nodes {
            let tags: Vec<String> = node
                .failure_domain
                .0
                .iter()
                .filter(|(k, _)| k != "rack" && k != "host")
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            let drv_list: Vec<String> = node
                .devices
                .values()
                .map(|d| format!("d{}:{:.0}TB", d.device_id, d.capacity_bytes as f64 / 1e12))
                .collect();
            println!(
                "    |- node-{} ({}) [{}] {}",
                node.node_id,
                tags.join(","),
                format!("{:?}", node.state).to_lowercase(),
                drv_list.join(" ")
            );
        }
    }
    if by_rack.len() > rack_limit {
        println!(
            "  ... ({} more rack(s); pass --max-racks-shown 0 to expand all)",
            by_rack.len() - rack_limit
        );
    }

    println!();
    println!("Overlapping Failure-Domain Matrix:");
    for (dim, vals) in &dims {
        let max_b = vals.values().map(|(_, b)| *b as f64).fold(0.0f64, f64::max);
        println!("  {dim} ({} domain(s)):", vals.len());
        for (v, (drv_cnt, bytes)) in vals {
            let tb = *bytes as f64 / 1e12;
            let pct = if total_bytes > 0 {
                (*bytes as f64 / total_bytes as f64) * 100.0
            } else {
                0.0
            };
            println!(
                "    {:<12} {:>5} drv {:>9.1} TB ({:>5.1}%) |{}",
                v,
                drv_cnt,
                tb,
                pct,
                ascii_bar(*bytes as f64, max_b, 20)
            );
        }
    }
    Ok(())
}

pub(crate) struct SimResult {
    pub total_drives: usize,
    pub samples: u64,
    pub total_violations: usize,
    pub sample_stripe: Vec<(usize, u64, String, String, String, String, usize)>,
    pub drive_cv_pct: f64,
}

pub(crate) fn simulate_placement(
    map: &ClusterMap,
    args: &PlaceSimArgs,
) -> Result<(SimResult, Vec<PlacementCandidate>, Vec<u64>, Vec<DomainConstraint>, Option<GroupAntiAffinity>, CalcScheme), String> {
    let scheme = CalcScheme::parse(&args.scheme)?;
    if !args.pg_count.is_power_of_two() || args.pg_count == 0 {
        return Err(format!(
            "invalid --pg-count {}: must be a non-zero power of two",
            args.pg_count
        ));
    }
    let need = scheme.total_shards() as usize;
    let mut constraints = Vec::with_capacity(args.domain_constraints.len());
    for c_str in &args.domain_constraints {
        constraints.push(DomainConstraint::parse(c_str).map_err(|e| e.to_string())?);
    }
    if constraints.is_empty() {
        constraints.push(DomainConstraint::max_one("rack"));
    }
    let group_count = match scheme {
        CalcScheme::Lrc { l, .. } | CalcScheme::UniformLrc { l, .. } => l as usize,
        CalcScheme::TamoBarg { n, r_loc, .. } => (n as usize) / (r_loc as usize + 1),
        _ => 1,
    };
    let anti_affinity = if args.anti_affinity_dims.is_empty() {
        None
    } else {
        Some(GroupAntiAffinity {
            group_count: group_count.max(1),
            dimensions: args.anti_affinity_dims.clone(),
        })
    };

    let mut candidates = Vec::new();
    let mut dev_meta: Vec<(u64, u64, String, String, String, String)> = Vec::new();
    for node in map.nodes.values() {
        if node.state != NodeState::Up {
            continue;
        }
        let rack = node.failure_domain.domain_at("rack").unwrap_or("-").to_string();
        let power = node.failure_domain.domain_at("power").unwrap_or("-").to_string();
        let cooling = node.failure_domain.domain_at("cooling").unwrap_or("-").to_string();
        let fw = node.failure_domain.domain_at("fw").unwrap_or("-").to_string();
        for dev in node.devices.values() {
            if dev.state != DeviceState::In {
                continue;
            }
            candidates.push(PlacementCandidate {
                id: dev.device_id,
                weight: dev.capacity_bytes.max(1) as f64,
                domains: node.failure_domain.0.clone(),
                fallback_domain: node.node_id.to_string(),
            });
            dev_meta.push((dev.device_id, node.node_id, rack.clone(), power.clone(), cooling.clone(), fw.clone()));
        }
    }

    let mut counts = vec![0u64; candidates.len()];
    let mut alloc = ChunkIdAllocator::with_instance_id(ChunkKind::DataExtent, 0x1234_5678);
    let range = alloc.alloc_range(args.samples);
    let mut total_violations = 0usize;
    let mut sample_stripe = Vec::new();
    let mut pg_memo: std::collections::HashMap<u64, Vec<usize>> = std::collections::HashMap::new();

    for (idx, chunk_id) in range.enumerate() {
        let pg_id = chunk_pg(chunk_id, args.pg_count);
        let is_new_pg = !pg_memo.contains_key(&pg_id);
        let selected = pg_memo.entry(pg_id).or_insert_with(|| {
            rank_candidates(
                1,
                pg_id,
                &candidates,
                &constraints,
                anti_affinity.as_ref(),
                Some(need),
            )
        });
        if is_new_pg {
            let audit = audit_placement(&candidates, selected, &constraints);
            for d in &audit.dimensions {
                total_violations += d.violations;
            }
        }
        for &c_idx in selected.iter() {
            counts[c_idx] += 1;
        }
        if idx == 0 {
            for (shard_idx, &c_idx) in selected.iter().enumerate() {
                let (dev_id, _node_id, ref rack, ref power, ref cooling, ref fw) = dev_meta[c_idx];
                sample_stripe.push((
                    shard_idx,
                    dev_id,
                    rack.clone(),
                    power.clone(),
                    cooling.clone(),
                    fw.clone(),
                    shard_idx % group_count.max(1),
                ));
            }
        }
    }

    // Compute capacity-normalized coefficient of variation (CV%) across drives.
    let total_weight: f64 = candidates.iter().map(|c| c.weight).sum();
    let total_hits: f64 = counts.iter().map(|&c| c as f64).sum();
    let mut ratios = Vec::with_capacity(candidates.len());
    for (c, &hit) in candidates.iter().zip(counts.iter()) {
        let expected = total_hits * (c.weight / total_weight.max(1.0));
        if expected > 0.0 {
            ratios.push(hit as f64 / expected);
        }
    }
    let mean = ratios.iter().sum::<f64>() / ratios.len().max(1) as f64;
    let var = ratios
        .iter()
        .map(|r| {
            let d = r - mean;
            d * d
        })
        .sum::<f64>()
        / ratios.len().max(1) as f64;
    let drive_cv_pct = var.sqrt() * 100.0;

    Ok((
        SimResult {
            total_drives: candidates.len(),
            samples: args.samples,
            total_violations,
            sample_stripe,
            drive_cv_pct,
        },
        candidates,
        counts,
        constraints,
        anti_affinity,
        scheme,
    ))
}

pub(crate) fn run_place_sim(
    live_map: Option<&ClusterMap>,
    args: &PlaceSimArgs,
    json: bool,
) -> Result<(), String> {
    let owned_map;
    let (map, source) = match live_map {
        Some(m) => (m, "live"),
        None => {
            owned_map = build_synthetic_map(&args.topo);
            (&owned_map, "synthetic")
        }
    };
    let (res, candidates, counts, constraints, _aa, scheme) = simulate_placement(map, args)?;
    let need = scheme.total_shards() as usize;

    if json {
        let stripe_json: Vec<_> = res
            .sample_stripe
            .iter()
            .map(|(s, d, r, p, c, f, g)| {
                serde_json::json!({
                    "shard": s,
                    "device_id": d,
                    "rack": r,
                    "power": p,
                    "cooling": c,
                    "fw": f,
                    "local_group": g,
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::json!({
                "source": source,
                "scheme": scheme.to_string(),
                "total_shards": need,
                "placed_in_sample": res.sample_stripe.len(),
                "eligible_drives": res.total_drives,
                "samples": res.samples,
                "pg_count": args.pg_count,
                "constraint_violations": res.total_violations,
                "drive_weight_cv_pct": res.drive_cv_pct,
                "sample_stripe": stripe_json,
            })
        );
        return Ok(());
    }

    println!(
        "Placement Simulation ({source}): scheme={scheme} (N={need}), samples={}, pg_count={}, drives={}",
        res.samples, args.pg_count, res.total_drives
    );
    let constraint_str: Vec<String> = constraints
        .iter()
        .map(|c| format!("{}:{}", c.dimension, c.max_per_domain))
        .collect();
    println!(
        "Constraints: [{}] | Unique-PG violations: {} | Capacity-weighted CV: {:.2}%",
        constraint_str.join(", "),
        res.total_violations,
        res.drive_cv_pct
    );

    // Per-drive balance histogram (top 16 drives by capacity/hit).
    let max_hit = counts.iter().copied().max().unwrap_or(1) as f64;
    let total_w: f64 = candidates.iter().map(|c| c.weight).sum();
    let total_h: f64 = counts.iter().map(|&c| c as f64).sum();
    println!();
    println!("Drive balance (first 12 drives vs ideal capacity share):");
    for (c, &hit) in candidates.iter().zip(counts.iter()).take(12) {
        let exp = total_h * (c.weight / total_w.max(1.0));
        let ratio = if exp > 0.0 { hit as f64 / exp } else { 0.0 };
        println!(
            "  d{:<4} ({:>5.1} TB) {:>6} hits (ideal {:>6.1}, {:>5.2}x) |{}",
            c.id,
            c.weight / 1e12,
            hit,
            exp,
            ratio,
            ascii_bar(hit as f64, max_hit, 24)
        );
    }

    println!();
    println!(
        "Sample stripe placement ({}/{} shards placed):",
        res.sample_stripe.len(),
        need
    );
    println!(
        "  {:<6} {:<6} {:<9} {:<9} {:<9} {:<9} {:<5}",
        "SHARD", "DEV", "RACK", "POWER", "COOLING", "FW", "GROUP"
    );
    for (s, d, r, p, c, f, g) in &res.sample_stripe {
        println!(
            "  {:<6} d{:<5} {:<9} {:<9} {:<9} {:<9} g{:<4}",
            s, d, r, p, c, f, g
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn place_sim_respects_overlapping_constraints_and_weights() {
        let topo = SyntheticTopoArgs {
            racks: 16,
            nodes_per_rack: 2,
            drives_per_node: 2,
            power_domains: 4,
            cooling_domains: 4,
            fw_cohorts: 4,
            drive_sizes_tb: vec![15.36, 30.72, 61.44],
            max_racks_shown: 4,
        };
        let args = PlaceSimArgs {
            topo: topo.clone(),
            scheme: "rs:8:3".to_string(),
            samples: 512,
            pg_count: 256,
            domain_constraints: vec!["rack:1".to_string(), "power:3".to_string()],
            anti_affinity_dims: Vec::new(),
        };
        let map = build_synthetic_map(&topo);
        let (res, _cands, _counts, _cons, _aa, scheme) = simulate_placement(&map, &args).unwrap();
        assert_eq!(scheme.total_shards(), 11);
        assert_eq!(res.sample_stripe.len(), 11);
        assert_eq!(res.total_violations, 0);
        assert!(res.drive_cv_pct < 25.0, "unexpectedly skewed CV: {}", res.drive_cv_pct);
    }
}
