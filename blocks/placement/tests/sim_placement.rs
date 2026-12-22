use std::collections::{HashMap, HashSet};

use morze_placement::{
    audit_placement, rank_candidates, DomainConstraint, GroupAntiAffinity, PlacementCandidate,
};

fn domain_of<'a>(c: &'a PlacementCandidate, dim: &str) -> &'a str {
    c.domains
        .iter()
        .find(|(k, _)| k == dim)
        .map(|(_, v)| v.as_str())
        .unwrap_or(c.fallback_domain.as_str())
}

#[test]
fn hierarchical_spread_az_rack_host_disk() {
    let mut candidates = Vec::new();
    let mut id = 1u64;
    for az in 0..3 {
        for rack in 0..2 {
            for host in 0..2 {
                for disk in 0..2 {
                    candidates.push(PlacementCandidate {
                        id,
                        weight: 1_000.0,
                        domains: vec![
                            ("az".to_string(), format!("az-{az}")),
                            ("rack".to_string(), format!("az-{az}-rack-{rack}")),
                            (
                                "host".to_string(),
                                format!("az-{az}-rack-{rack}-host-{host}"),
                            ),
                            ("disk".to_string(), format!("disk-{id}-{disk}")),
                        ],
                        fallback_domain: format!("fb-{id}"),
                    });
                    id += 1;
                }
            }
        }
    }

    // At most 1 per az (3 AZs available) => max 3 selected.
    let az_only = [DomainConstraint::max_one("az")];
    let sel_az = rank_candidates(1, 100, &candidates, &az_only, None, Some(5));
    assert_eq!(sel_az.len(), 3);
    assert!(audit_placement(&candidates, &sel_az, &az_only).feasible);

    // At most 1 per rack (6 racks available) and 2 per az => all 6 selected.
    let az_rack = [
        DomainConstraint::parse("az:2").unwrap(),
        DomainConstraint::max_one("rack"),
        DomainConstraint::max_one("host"),
        DomainConstraint::max_one("disk"),
    ];
    let sel = rank_candidates(1, 200, &candidates, &az_rack, None, Some(6));
    assert_eq!(sel.len(), 6);
    let audit = audit_placement(&candidates, &sel, &az_rack);
    assert!(audit.feasible);
    assert_eq!(audit.dimensions[0].max_observed, 2);
    assert_eq!(audit.dimensions[1].max_observed, 1);
}

#[test]
fn overlapping_domains_zero_violations_1000_pgs() {
    // 16 racks x 2 hosts, with 8 PDUs and 8 switches crossing rack boundaries.
    let mut candidates = Vec::new();
    let mut id = 1u64;
    for rack in 0..16 {
        for host in 0..2 {
            let pdu = (rack + host * 3) % 8;
            let switch = (rack * 2 + host) % 8;
            candidates.push(PlacementCandidate {
                id,
                weight: 100.0,
                domains: vec![
                    ("rack".to_string(), format!("rack-{rack}")),
                    ("power".to_string(), format!("pdu-{pdu}")),
                    ("net".to_string(), format!("sw-{switch}")),
                ],
                fallback_domain: format!("fb-{id}"),
            });
            id += 1;
        }
    }

    let constraints = [
        DomainConstraint::max_one("rack"),
        DomainConstraint::parse("power:2").unwrap(),
        DomainConstraint::parse("net:2").unwrap(),
    ];

    for pg in 0..1_000u64 {
        let sel = rank_candidates(1, pg, &candidates, &constraints, None, Some(10));
        assert_eq!(sel.len(), 10, "pg {pg} failed to place 10 shards");
        let audit = audit_placement(&candidates, &sel, &constraints);
        assert!(audit.feasible, "pg {pg} audit failed: {audit:?}");
        for d in &audit.dimensions {
            assert_eq!(d.violations, 0);
        }
    }
}

#[test]
fn lrc_local_group_anti_affinity_32_2_2() {
    // 32+2+2 = 36 shards across 18 racks (2 hosts/rack), rack:2,
    // with 2 local groups ensuring no two shards in idx % 2 share a rack.
    let mut candidates = Vec::new();
    let mut id = 1u64;
    for rack in 0..18 {
        for host in 0..2 {
            candidates.push(PlacementCandidate {
                id,
                weight: 1.0,
                domains: vec![
                    ("rack".to_string(), format!("rack-{rack}")),
                    ("host".to_string(), format!("host-{rack}-{host}")),
                ],
                fallback_domain: format!("fb-{id}"),
            });
            id += 1;
        }
    }

    let constraints = [DomainConstraint::parse("rack:2").unwrap()];
    let aa = GroupAntiAffinity {
        group_count: 2,
        dimensions: vec!["rack".to_string()],
    };

    for pg in 0..64u64 {
        let sel = rank_candidates(7, pg, &candidates, &constraints, Some(&aa), Some(36));
        assert_eq!(sel.len(), 36, "pg {pg} placed only {}", sel.len());
        let audit = audit_placement(&candidates, &sel, &constraints);
        assert!(audit.feasible, "pg {pg} audit failed: {audit:?}");

        let mut group_racks: [HashSet<&str>; 2] = [HashSet::new(), HashSet::new()];
        for (shard_idx, &cand_idx) in sel.iter().enumerate() {
            let g = shard_idx % 2;
            let rack = domain_of(&candidates[cand_idx], "rack");
            assert!(
                group_racks[g].insert(rack),
                "pg {pg}: duplicate rack {rack} in local group {g}"
            );
        }
    }
}

#[test]
fn hrw_movement_stability_add_drive() {
    let make_cluster = |count: u64| -> Vec<PlacementCandidate> {
        (1..=count)
            .map(|id| PlacementCandidate {
                id,
                weight: 1.0,
                domains: vec![("disk".to_string(), format!("disk-{id}"))],
                fallback_domain: format!("disk-{id}"),
            })
            .collect()
    };

    let before = make_cluster(40);
    let after = make_cluster(41);
    let constraints = [DomainConstraint::max_one("disk")];

    let total_pgs = 10_000u64;
    let mut moved = 0u64;
    for pg in 0..total_pgs {
        let b = rank_candidates(1, pg, &before, &constraints, None, Some(1))[0];
        let a = rank_candidates(1, pg, &after, &constraints, None, Some(1))[0];
        if before[b].id != after[a].id {
            moved += 1;
        }
    }

    let fraction = moved as f64 / total_pgs as f64;
    let expected = 1.0 / 41.0;
    assert!(
        (fraction - expected).abs() < 0.015,
        "expected ~{expected:.4} moved, got {fraction:.4} ({moved}/{total_pgs})"
    );
}

#[test]
fn infeasible_topology_detection() {
    let mut candidates = Vec::new();
    for i in 0..6u64 {
        candidates.push(PlacementCandidate {
            id: i + 1,
            weight: 1.0,
            domains: vec![("rack".to_string(), format!("rack-{}", i % 2))],
            fallback_domain: format!("fb-{i}"),
        });
    }

    let constraints = [DomainConstraint::max_one("rack")];
    let selected = rank_candidates(1, 0, &candidates, &constraints, None, Some(4));
    assert!(selected.len() < 4, "expected fewer than 4 candidates");
    assert_eq!(selected.len(), 2);

    // Manually construct a violating placement of 4 shards across 2 racks.
    let audit = audit_placement(&candidates, &[0, 1, 2, 3], &constraints);
    assert!(!audit.feasible);
    assert_eq!(audit.dimensions[0].max_observed, 2);
    assert_eq!(audit.dimensions[0].violations, 2);

    let mut per_rack = HashMap::new();
    for &idx in &selected {
        *per_rack
            .entry(domain_of(&candidates[idx], "rack"))
            .or_insert(0usize) += 1;
    }
    assert!(per_rack.values().all(|&c| c <= 1));
}
