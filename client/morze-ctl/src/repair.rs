//! Repair queue, cluster scan, and corrupt-chunk reporting commands for `morze-ctl`.

use std::fmt::Write as _;

use clap::Subcommand;
use cnode::placement::chunk_pg;
use cnode::{validate_pg_count, ClusterMap};
use rnode::{
    enqueue_or_escalate_job, list_jobs_by_priority, scan_cluster_map_for_degraded_pgs,
    CnodeRepairCoord, RepairCoord, RepairJob, RepairPriority, RepairTarget,
};

use crate::format::{format_protection, now_ms};
use crate::CliError;

#[derive(Subcommand, Debug, Clone)]
pub(crate) enum RepairAction {
    /// List repair jobs sorted by priority
    Queue,
    /// Scan cluster map for degraded PGs and enqueue repair jobs
    Scan,
    /// Report a corrupt/missing chunk on a specific device
    ReportCorrupt {
        /// Pool ID
        #[arg(long)]
        pool: u32,
        /// Chunk ID (u128)
        #[arg(long)]
        chunk: u128,
        /// Damaged device ID
        #[arg(long)]
        device: u64,
        /// Surviving shard count (optional; defaults to total_shards - 1)
        #[arg(long)]
        surviving: Option<u8>,
    },
}

fn format_priority(prio: Option<RepairPriority>) -> String {
    match prio {
        Some(p) => format!("{:?}", p.urgency()),
        None => "UNRECOVERABLE".to_string(),
    }
}

pub(crate) fn format_repair_queue_table(jobs: &[(RepairJob, Option<RepairPriority>)]) -> String {
    if jobs.is_empty() {
        return "repair queue is empty\n".to_string();
    }
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{:<28} {:<14} {:<10} {:<10} {:<20} {}",
        "JOB_ID", "STATUS", "SURVIVING", "REPAIRED", "PROTECTION", "PRIORITY"
    );
    for (job, prio) in jobs {
        let _ = writeln!(
            out,
            "{:<28} {:<14} {:<10} {:<10} {:<20} {}",
            job.job_id,
            format!("{:?}", job.status),
            job.surviving_shards,
            job.repaired_chunks,
            format_protection(job.target.protection()),
            format_priority(*prio)
        );
    }
    out
}

fn validate_report_corrupt(
    map: &ClusterMap,
    pool: u32,
    chunk: u128,
    device: u64,
    surviving: Option<u8>,
) -> Result<(RepairTarget, u8, bool), CliError> {
    let pool_rec = map
        .pools
        .get(&pool)
        .ok_or_else(|| CliError::usage(format!("invalid --pool {pool}: pool not found in cluster map")))?;
    validate_pg_count(pool_rec.pg_count).map_err(|e| {
        CliError::usage(format!("invalid --pg configuration for pool {pool}: {e}"))
    })?;
    let protection = pool_rec.policy.default_protection;
    protection.validate().map_err(|e| {
        CliError::usage(format!(
            "invalid protection for pool {pool} ({}): {e}",
            format_protection(&protection)
        ))
    })?;
    let total = protection.total_shards();
    if total == 0 || total > u8::MAX as usize {
        return Err(CliError::usage(format!(
            "invalid protection for pool {pool} ({}): total shards {total} out of range 1..={}",
            format_protection(&protection),
            u8::MAX
        )));
    }
    let total_shards = total as u8;
    let surviving_shards = match surviving {
        Some(s) if s > total_shards => {
            return Err(CliError::usage(format!(
                "invalid --surviving {s}: must be <= total shards {total_shards} for pool {pool} ({})",
                format_protection(&protection)
            )));
        }
        Some(s) => s,
        None => total_shards.saturating_sub(1),
    };
    let pg_id = chunk_pg(chunk, pool_rec.pg_count);
    let target = RepairTarget::Chunk {
        pool_id: pool,
        chunk_id: chunk,
        pg_id,
        bad_devices: vec![device],
        protection,
    };
    Ok((target, surviving_shards, pool_rec.policy.is_meta))
}

pub(crate) fn format_repair_queue_json(
    jobs: &[(RepairJob, Option<RepairPriority>)],
) -> Result<String, CliError> {
    let out: Vec<_> = jobs
        .iter()
        .map(|(job, prio)| {
            serde_json::json!({
                "job": job,
                "protection": format_protection(job.target.protection()),
                "priority": prio,
                "urgency": prio.map(|p| p.urgency()),
            })
        })
        .collect();
    serde_json::to_string_pretty(&out).map_err(|e| CliError::runtime(e.to_string()))
}

pub(crate) fn run_repair(
    action: &RepairAction,
    coord: &mut CnodeRepairCoord,
    json: bool,
) -> Result<(), CliError> {
    handle_repair(action, coord, json, now_ms())
}

pub(crate) fn handle_repair<C: RepairCoord + ?Sized>(
    action: &RepairAction,
    coord: &mut C,
    json: bool,
    now_ms: u64,
) -> Result<(), CliError> {
    match action {
        RepairAction::Queue => {
            let jobs = list_jobs_by_priority(coord)
                .map_err(|e| CliError::runtime(format!("repair queue failed: {e}")))?;
            if json {
                println!("{}", format_repair_queue_json(&jobs)?);
            } else {
                print!("{}", format_repair_queue_table(&jobs));
            }
        }
        RepairAction::Scan => {
            let jobs = scan_cluster_map_for_degraded_pgs(coord, now_ms)
                .map_err(|e| CliError::runtime(format!("repair scan failed: {e}")))?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&jobs)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                );
            } else {
                println!("enqueued/updated {} degraded PG repair job(s)", jobs.len());
                for job in jobs {
                    println!(
                        "  {} status={:?} surviving={} protection={}",
                        job.job_id,
                        job.status,
                        job.surviving_shards,
                        format_protection(job.target.protection())
                    );
                }
            }
        }
        RepairAction::ReportCorrupt {
            pool,
            chunk,
            device,
            surviving,
        } => {
            let (target, surviving_shards, is_meta_pool) =
                validate_report_corrupt(coord.get_map(), *pool, *chunk, *device, *surviving)?;
            let protection = *target.protection();
            let job_id = format!("chunk-{pool}-{chunk}");
            let job = enqueue_or_escalate_job(
                coord,
                job_id,
                target,
                surviving_shards,
                0,
                is_meta_pool,
                now_ms,
            )
            .map_err(|e| CliError::runtime(format!("report-corrupt failed: {e}")))?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&job)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                );
            } else {
                println!(
                    "enqueued {} (status={:?}, surviving={}, device={}, protection={})",
                    job.job_id,
                    job.status,
                    job.surviving_shards,
                    device,
                    format_protection(&protection)
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ops::Bound;
    use std::process::ExitCode;

    use clap::Parser;
    use cnode::{
        CnodeCommand, CnodeState, KvEntry, LeaseRecord, MapEpoch, PoolPolicy, ProtectionSpec,
    };
    use morze_placement::FlushPolicy;
    use rnode::RepairError;

    use super::*;
    use crate::{Cli, Command};

    struct MemCoord {
        state: CnodeState,
    }

    impl MemCoord {
        fn with_pool(pool_id: u32, pg_count: u64, protection: ProtectionSpec) -> Self {
            let mut state = CnodeState::new(1);
            let policy = PoolPolicy {
                device_class: None,
                failure_domain_level: "rack".to_string(),
                flush_policy: FlushPolicy::Fsync,
                default_protection: protection,
                allowed_protections: vec![protection],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            };
            state
                .apply(CnodeCommand::CreatePool {
                    pool_id,
                    name: format!("pool-{pool_id}"),
                    policy,
                    pg_count,
                })
                .expect("create pool");
            Self { state }
        }
    }

    impl RepairCoord for MemCoord {
        fn get_map(&self) -> &ClusterMap {
            &self.state.map
        }

        fn propose(&mut self, cmd: CnodeCommand) -> Result<MapEpoch, RepairError> {
            Ok(self.state.apply(cmd)?)
        }

        fn kv_get(&self, key: &str) -> Result<Option<KvEntry>, RepairError> {
            Ok(self.state.kv.get(key).cloned())
        }

        fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, RepairError> {
            Ok(self
                .state
                .kv
                .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
                .take_while(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }

        fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, RepairError> {
            Ok(self.state.leases.get(key).cloned())
        }

        fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, LeaseRecord>, RepairError> {
            Ok(self
                .state
                .leases
                .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
                .take_while(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }
    }

    #[test]
    fn cli_parses_repair_subcommands() {
        let q = Cli::try_parse_from(["morze-ctl", "--cnode-anchor", "/tmp/a.json", "repair", "queue"])
            .expect("parse repair queue");
        assert!(matches!(
            q.command,
            Command::Repair {
                action: RepairAction::Queue
            }
        ));

        let s = Cli::try_parse_from(["morze-ctl", "--cnode-anchor", "/tmp/a.json", "repair", "scan"])
            .expect("parse repair scan");
        assert!(matches!(
            s.command,
            Command::Repair {
                action: RepairAction::Scan
            }
        ));

        let rc = Cli::try_parse_from([
            "morze-ctl",
            "--cnode-anchor",
            "/tmp/a.json",
            "repair",
            "report-corrupt",
            "--pool",
            "3",
            "--chunk",
            "42",
            "--device",
            "7",
            "--surviving",
            "2",
        ])
        .expect("parse repair report-corrupt");
        match rc.command {
            Command::Repair {
                action:
                    RepairAction::ReportCorrupt {
                        pool,
                        chunk,
                        device,
                        surviving,
                    },
            } => {
                assert_eq!(pool, 3);
                assert_eq!(chunk, 42);
                assert_eq!(device, 7);
                assert_eq!(surviving, Some(2));
            }
            _ => panic!("expected Repair::ReportCorrupt"),
        }
    }

    #[test]
    fn report_corrupt_rejects_surviving_above_total_with_exit_code_2() {
        let mut coord = MemCoord::with_pool(1, 64, ProtectionSpec::Replicate { n: 3, w: 2 });
        let err = handle_repair(
            &RepairAction::ReportCorrupt {
                pool: 1,
                chunk: 99,
                device: 5,
                surviving: Some(4),
            },
            &mut coord,
            false,
            1_000,
        )
        .expect_err("surviving > total_shards must fail");
        assert_eq!(err.exit_code(), ExitCode::from(2));
        assert!(
            err.message().contains("invalid --surviving 4"),
            "unexpected error: {}",
            err.message()
        );
        assert!(
            err.message().contains("rep 3/2"),
            "expected formatted protection in error: {}",
            err.message()
        );
        assert!(
            coord.state.kv.is_empty(),
            "rejected report-corrupt must not enqueue a job"
        );
    }

    #[test]
    fn report_corrupt_rejects_missing_pool_and_bad_pg_with_exit_code_2() {
        let mut coord = MemCoord::with_pool(1, 64, ProtectionSpec::Replicate { n: 3, w: 2 });
        let missing = handle_repair(
            &RepairAction::ReportCorrupt {
                pool: 999,
                chunk: 1,
                device: 1,
                surviving: None,
            },
            &mut coord,
            false,
            1_000,
        )
        .expect_err("missing pool must fail");
        assert_eq!(missing.exit_code(), ExitCode::from(2));
        assert!(missing.message().contains("invalid --pool 999"));

        // Corrupt pg_count directly to confirm validation rejects non-power-of-two counts.
        coord
            .state
            .map
            .pools
            .get_mut(&1)
            .expect("pool 1 exists")
            .pg_count = 30;
        let bad_pg = handle_repair(
            &RepairAction::ReportCorrupt {
                pool: 1,
                chunk: 1,
                device: 1,
                surviving: Some(2),
            },
            &mut coord,
            false,
            1_000,
        )
        .expect_err("non-power-of-two pg_count must fail");
        assert_eq!(bad_pg.exit_code(), ExitCode::from(2));
        assert!(bad_pg.message().contains("invalid --pg"));
    }

    #[test]
    fn report_corrupt_accepts_boundary_and_formats_priority_queue() {
        let mut coord = MemCoord::with_pool(
            1,
            64,
            ProtectionSpec::Ec {
                k: 4,
                m: 2,
                stripe_unit: 4096,
            },
        );
        // Boundary: surviving == total_shards (6) is allowed.
        handle_repair(
            &RepairAction::ReportCorrupt {
                pool: 1,
                chunk: 10,
                device: 1,
                surviving: Some(6),
            },
            &mut coord,
            false,
            1_000,
        )
        .expect("surviving == total_shards should succeed");
        // Critical: surviving == k (4) => slack 0.
        handle_repair(
            &RepairAction::ReportCorrupt {
                pool: 1,
                chunk: 20,
                device: 2,
                surviving: Some(4),
            },
            &mut coord,
            false,
            1_000,
        )
        .expect("surviving == k should succeed");
        // Unrecoverable: surviving < k (3).
        handle_repair(
            &RepairAction::ReportCorrupt {
                pool: 1,
                chunk: 30,
                device: 3,
                surviving: Some(3),
            },
            &mut coord,
            false,
            1_000,
        )
        .expect("unrecoverable report should enqueue for operator visibility");

        let jobs = list_jobs_by_priority(&coord).expect("list jobs");
        assert_eq!(jobs.len(), 3);
        let table = format_repair_queue_table(&jobs);
        assert!(table.contains("ec 4+2 (4096B)"));
        assert!(table.contains("Critical { slack: 0 }"));
        assert!(table.contains("Normal { slack: 2 }"));
        assert!(table.contains("UNRECOVERABLE"));
        let crit_pos = table.find("chunk-1-20").expect("critical job row");
        let norm_pos = table.find("chunk-1-10").expect("normal job row");
        let unrec_pos = table.find("chunk-1-30").expect("unrecoverable job row");
        assert!(crit_pos < norm_pos, "critical job must sort before normal");
        assert!(norm_pos < unrec_pos, "recoverable jobs must sort before unrecoverable");

        assert_eq!(
            format_repair_queue_table(&[]),
            "repair queue is empty\n"
        );

        let json_text = format_repair_queue_json(&jobs).expect("serialize queue json");
        let parsed: serde_json::Value =
            serde_json::from_str(&json_text).expect("parse queue json");
        let arr = parsed.as_array().expect("json array");
        assert_eq!(arr.len(), 3);
        assert_eq!(arr[0]["job"]["job_id"], "chunk-1-20");
        assert!(arr[0]["priority"].is_object(), "priority must be structured JSON");
        assert_eq!(arr[0]["priority"]["slack_inv"], u8::MAX);
        assert_eq!(arr[0]["urgency"], serde_json::json!({ "Critical": { "slack": 0 } }));
        assert_eq!(arr[1]["job"]["job_id"], "chunk-1-10");
        assert_eq!(arr[1]["urgency"], serde_json::json!({ "Normal": { "slack": 2 } }));
        assert_eq!(arr[2]["job"]["job_id"], "chunk-1-30");
        assert!(arr[2]["priority"].is_null());
        assert!(arr[2]["urgency"].is_null());
    }

    #[test]
    fn report_corrupt_rejects_invalid_pool_protection_with_exit_code_2() {
        let mut coord = MemCoord::with_pool(1, 64, ProtectionSpec::Replicate { n: 3, w: 2 });
        coord
            .state
            .map
            .pools
            .get_mut(&1)
            .expect("pool 1 exists")
            .policy
            .default_protection = ProtectionSpec::Replicate { n: 0, w: 0 };
        let err = handle_repair(
            &RepairAction::ReportCorrupt {
                pool: 1,
                chunk: 1,
                device: 1,
                surviving: Some(0),
            },
            &mut coord,
            false,
            1_000,
        )
        .expect_err("invalid protection must fail");
        assert_eq!(err.exit_code(), ExitCode::from(2));
        assert!(err.message().contains("invalid protection"));
    }
}
