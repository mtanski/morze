//! Generic Raft-replicated KV store, leases, and atomic CAS transactions.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::map::{MapError, NodeId};

/// A versioned key-value entry stored in `ClusterMap::kv`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvEntry {
    pub value: Vec<u8>,
    pub version: u64,
    #[serde(default)]
    pub lease_key: Option<String>,
}

/// A Raft-replicated lease record stored in `ClusterMap::leases`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRecord {
    pub key: String,
    #[serde(default)]
    pub owner: Option<NodeId>,
    #[serde(default)]
    pub lease_epoch: u64,
    #[serde(default)]
    pub lease_until_ms: u64,
}

/// Precondition checked atomically before applying `KvOp`s in a `KvTxn`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvCompare {
    Exists(String),
    NotExists(String),
    VersionEq { key: String, version: u64 },
    LeaseEpochEq { lease_key: String, epoch: u64 },
}

/// Mutation applied atomically in a `KvTxn` once all compares pass.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvOp {
    Put {
        key: String,
        value: Vec<u8>,
        lease_key: Option<String>,
    },
    Delete {
        key: String,
    },
}

/// Acquire or renew a lease on `key` for `owner`.
///
/// - If held by `owner` and not expired, extends `lease_until_ms` and returns `Ok(false)`
///   without bumping `lease_epoch` or `map_epoch`.
/// - If held by another node and not expired, returns `Err(MapError::LeaseHeld { .. })`.
/// - If unheld or expired, increments `lease_epoch`, sets `owner = Some(owner)` and
///   `lease_until_ms`, and returns `Ok(true)`.
pub fn acquire_lease(
    leases: &mut BTreeMap<String, LeaseRecord>,
    key: String,
    owner: NodeId,
    lease_until_ms: u64,
    now_ms: u64,
) -> Result<bool, MapError> {
    if lease_until_ms <= now_ms {
        return Err(MapError::TxnFailed(format!(
            "lease_until_ms ({lease_until_ms}) must be > now_ms ({now_ms})"
        )));
    }
    if let Some(rec) = leases.get_mut(&key) {
        if let Some(holder) = rec.owner {
            if rec.lease_until_ms > now_ms {
                if holder == owner {
                    rec.lease_until_ms = rec.lease_until_ms.max(lease_until_ms);
                    return Ok(false);
                }
                return Err(MapError::LeaseHeld {
                    key,
                    holder,
                    until_ms: rec.lease_until_ms,
                });
            }
        }
        rec.lease_epoch += 1;
        rec.owner = Some(owner);
        rec.lease_until_ms = lease_until_ms;
        return Ok(true);
    }

    leases.insert(
        key.clone(),
        LeaseRecord {
            key,
            owner: Some(owner),
            lease_epoch: 1,
            lease_until_ms,
        },
    );
    Ok(true)
}

/// Atomically check all `compares` and, if they all pass, apply all `ops`.
///
/// Returns `Ok(true)` if any op changed state, or `Err(MapError::TxnFailed(..))`
/// without mutating state if any compare fails.
pub fn kv_txn(
    kv: &mut BTreeMap<String, KvEntry>,
    leases: &BTreeMap<String, LeaseRecord>,
    compares: Vec<KvCompare>,
    ops: Vec<KvOp>,
    now_ms: u64,
) -> Result<bool, MapError> {
    for cmp in &compares {
        match cmp {
            KvCompare::Exists(key) => {
                if !kv.contains_key(key) {
                    return Err(MapError::TxnFailed(format!("key {key:?} does not exist")));
                }
            }
            KvCompare::NotExists(key) => {
                if kv.contains_key(key) {
                    return Err(MapError::TxnFailed(format!("key {key:?} already exists")));
                }
            }
            KvCompare::VersionEq { key, version } => {
                let actual = kv.get(key).map(|e| e.version).unwrap_or(0);
                if actual != *version {
                    return Err(MapError::TxnFailed(format!(
                        "key {key:?} version mismatch: expected {version}, got {actual}"
                    )));
                }
            }
            KvCompare::LeaseEpochEq { lease_key, epoch } => {
                let actual = leases
                    .get(lease_key)
                    .filter(|l| l.owner.is_some() && l.lease_until_ms > now_ms)
                    .map(|l| l.lease_epoch);
                if actual != Some(*epoch) {
                    return Err(MapError::TxnFailed(format!(
                        "lease {lease_key:?} epoch mismatch: expected {epoch}, got {actual:?}"
                    )));
                }
            }
        }
    }

    let mut changed = false;
    for op in ops {
        match op {
            KvOp::Put {
                key,
                value,
                lease_key,
            } => {
                let next_version = kv.get(&key).map(|e| e.version + 1).unwrap_or(1);
                kv.insert(
                    key,
                    KvEntry {
                        value,
                        version: next_version,
                        lease_key,
                    },
                );
                changed = true;
            }
            KvOp::Delete { key } => {
                if kv.remove(&key).is_some() {
                    changed = true;
                }
            }
        }
    }
    Ok(changed)
}

/// Expire any lease whose `lease_until_ms <= now_ms`, preserving monotonic `lease_epoch`.
pub fn expire_leases(leases: &mut BTreeMap<String, LeaseRecord>, now_ms: u64) -> bool {
    let mut changed = false;
    for rec in leases.values_mut() {
        if rec.owner.is_some() && rec.lease_until_ms <= now_ms {
            rec.owner = None;
            changed = true;
        }
    }
    changed
}

/// Explicitly release a lease if it is currently held by `owner` at `lease_epoch`.
/// Preserves monotonic `lease_epoch` and is idempotent.
pub fn release_lease(
    leases: &mut BTreeMap<String, LeaseRecord>,
    key: &str,
    owner: NodeId,
    lease_epoch: u64,
) -> bool {
    if let Some(rec) = leases.get_mut(key) {
        if rec.owner == Some(owner) && rec.lease_epoch == lease_epoch {
            rec.owner = None;
            rec.lease_until_ms = 0;
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::map::CnodeCommand;
    use crate::state::CnodeState;

    #[test]
    fn lease_acquire_renew_expire_takeover_and_monotonic_epoch() {
        let mut map = CnodeState::new(42);

        // Node 10 acquires lease -> lease_epoch 1; map_epoch stays 0.
        let e1 = map
            .apply(CnodeCommand::AcquireLease {
                key: "shard/0".to_string(),
                owner: 10,
                lease_until_ms: 1000,
                now_ms: 100,
            })
            .unwrap();
        assert_eq!(e1, 0);
        assert_eq!(map.leases["shard/0"].owner, Some(10));
        assert_eq!(map.leases["shard/0"].lease_epoch, 1);

        // Node 20 cannot steal active lease.
        let err = map
            .apply(CnodeCommand::AcquireLease {
                key: "shard/0".to_string(),
                owner: 20,
                lease_until_ms: 2000,
                now_ms: 500,
            })
            .unwrap_err();
        assert!(matches!(
            err,
            MapError::LeaseHeld {
                key,
                holder: 10,
                until_ms: 1000
            } if key == "shard/0"
        ));

        // Node 10 renewal does not bump map_epoch or lease_epoch.
        let e_renew = map
            .apply(CnodeCommand::AcquireLease {
                key: "shard/0".to_string(),
                owner: 10,
                lease_until_ms: 1500,
                now_ms: 500,
            })
            .unwrap();
        assert_eq!(e_renew, 0);
        assert_eq!(map.leases["shard/0"].lease_epoch, 1);
        assert_eq!(map.leases["shard/0"].lease_until_ms, 1500);

        // Expire lease: owner becomes None, lease_epoch stays 1, map_epoch stays 0.
        let e_exp = map
            .apply(CnodeCommand::ExpireLeases { now_ms: 1500 })
            .unwrap();
        assert_eq!(e_exp, 0);
        assert_eq!(map.leases["shard/0"].owner, None);
        assert_eq!(map.leases["shard/0"].lease_epoch, 1);

        // Expiring again is a no-op.
        let e_exp2 = map
            .apply(CnodeCommand::ExpireLeases { now_ms: 2000 })
            .unwrap();
        assert_eq!(e_exp2, 0);

        // Node 20 takes over -> lease_epoch increments monotonically to 2.
        let e_take = map
            .apply(CnodeCommand::AcquireLease {
                key: "shard/0".to_string(),
                owner: 20,
                lease_until_ms: 3000,
                now_ms: 2000,
            })
            .unwrap();
        assert_eq!(e_take, 0);
        assert_eq!(map.leases["shard/0"].owner, Some(20));
        assert_eq!(map.leases["shard/0"].lease_epoch, 2);

        // ReleaseLease clears owner, preserves lease_epoch, and does not bump map_epoch.
        let e_rel = map
            .apply(CnodeCommand::ReleaseLease {
                key: "shard/0".to_string(),
                owner: 20,
                lease_epoch: 2,
            })
            .unwrap();
        assert_eq!(e_rel, 0);
        assert_eq!(map.leases["shard/0"].owner, None);
        assert_eq!(map.leases["shard/0"].lease_epoch, 2);
        assert_eq!(map.leases["shard/0"].lease_until_ms, 0);
    }

    #[test]
    fn zombie_cas_rejected_by_lease_epoch_eq() {
        let mut map = CnodeState::new(7);
        map.apply(CnodeCommand::AcquireLease {
            key: "lock/a".to_string(),
            owner: 1,
            lease_until_ms: 1000,
            now_ms: 0,
        })
        .unwrap();
        map.apply(CnodeCommand::ExpireLeases { now_ms: 1000 })
            .unwrap();
        map.apply(CnodeCommand::AcquireLease {
            key: "lock/a".to_string(),
            owner: 2,
            lease_until_ms: 2000,
            now_ms: 1000,
        })
        .unwrap();
        assert_eq!(map.leases["lock/a"].lease_epoch, 2);

        // Zombie owner 1 tries to write with stale epoch 1 -> rejected, no mutation.
        let err = map
            .apply(CnodeCommand::KvTxn {
                compares: vec![KvCompare::LeaseEpochEq {
                    lease_key: "lock/a".to_string(),
                    epoch: 1,
                }],
                ops: vec![KvOp::Put {
                    key: "data/a".to_string(),
                    value: b"stale".to_vec(),
                    lease_key: Some("lock/a".to_string()),
                }],
            })
            .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert!(!map.kv.contains_key("data/a"));

        // Current owner 2 succeeds with epoch 2.
        map.apply(CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: "lock/a".to_string(),
                epoch: 2,
            }],
            ops: vec![KvOp::Put {
                key: "data/a".to_string(),
                value: b"fresh".to_vec(),
                lease_key: Some("lock/a".to_string()),
            }],
        })
        .unwrap();
        assert_eq!(map.kv["data/a"].value, b"fresh");
        assert_eq!(map.kv["data/a"].version, 1);
    }

    #[test]
    fn multi_key_atomic_kv_txn() {
        let mut map = CnodeState::new(99);

        // Initial multi-key put guarded by NotExists.
        map.apply(CnodeCommand::KvTxn {
            compares: vec![
                KvCompare::NotExists("k1".to_string()),
                KvCompare::NotExists("k2".to_string()),
            ],
            ops: vec![
                KvOp::Put {
                    key: "k1".to_string(),
                    value: b"v1".to_vec(),
                    lease_key: None,
                },
                KvOp::Put {
                    key: "k2".to_string(),
                    value: b"v2".to_vec(),
                    lease_key: None,
                },
            ],
        })
        .unwrap();
        assert_eq!(map.kv["k1"].version, 1);
        assert_eq!(map.kv["k2"].version, 1);

        // Failing compare leaves neither key modified.
        let err = map
            .apply(CnodeCommand::KvTxn {
                compares: vec![
                    KvCompare::Exists("k1".to_string()),
                    KvCompare::VersionEq {
                        key: "k2".to_string(),
                        version: 99,
                    },
                ],
                ops: vec![
                    KvOp::Put {
                        key: "k1".to_string(),
                        value: b"v1-new".to_vec(),
                        lease_key: None,
                    },
                    KvOp::Delete {
                        key: "k2".to_string(),
                    },
                ],
            })
            .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert_eq!(map.kv["k1"].value, b"v1");
        assert_eq!(map.kv["k1"].version, 1);
        assert!(map.kv.contains_key("k2"));

        // Matching compare applies both Put (version 2) and Delete atomically.
        map.apply(CnodeCommand::KvTxn {
            compares: vec![
                KvCompare::Exists("k1".to_string()),
                KvCompare::VersionEq {
                    key: "k2".to_string(),
                    version: 1,
                },
            ],
            ops: vec![
                KvOp::Put {
                    key: "k1".to_string(),
                    value: b"v1-new".to_vec(),
                    lease_key: None,
                },
                KvOp::Delete {
                    key: "k2".to_string(),
                },
            ],
        })
        .unwrap();
        assert_eq!(map.kv["k1"].value, b"v1-new");
        assert_eq!(map.kv["k1"].version, 2);
        assert!(!map.kv.contains_key("k2"));
    }

    #[test]
    fn json_backwards_compat_defaults_kv_and_leases() {
        let legacy_json = br#"{
            "map": {
                "cluster_uuid": 123,
                "map_epoch": 5,
                "nodes": {},
                "pools": {},
                "acting_overrides": []
            }
        }"#;
        let decoded: CnodeState = serde_json::from_slice(legacy_json).unwrap();
        assert_eq!(decoded.map.cluster_uuid, 123);
        assert_eq!(decoded.map.map_epoch, 5);
        assert!(decoded.kv.is_empty());
        assert!(decoded.leases.is_empty());
    }

    #[test]
    fn kv_txn_rejects_expired_lease_even_before_expire_leases_runs() {
        let mut kv = BTreeMap::new();
        let mut leases = BTreeMap::new();
        acquire_lease(&mut leases, "lock/exp".to_string(), 1, 1000, 100).unwrap();

        // Active at now_ms = 999 succeeds.
        let ok = kv_txn(
            &mut kv,
            &leases,
            vec![KvCompare::LeaseEpochEq {
                lease_key: "lock/exp".to_string(),
                epoch: 1,
            }],
            vec![KvOp::Put {
                key: "k1".to_string(),
                value: b"ok".to_vec(),
                lease_key: Some("lock/exp".to_string()),
            }],
            999,
        );
        assert!(ok.is_ok());

        // Expired at now_ms = 1000 fails even though owner is still Some(1).
        let err = kv_txn(
            &mut kv,
            &leases,
            vec![KvCompare::LeaseEpochEq {
                lease_key: "lock/exp".to_string(),
                epoch: 1,
            }],
            vec![KvOp::Put {
                key: "k1".to_string(),
                value: b"stale".to_vec(),
                lease_key: Some("lock/exp".to_string()),
            }],
            1000,
        )
        .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert_eq!(kv["k1"].value, b"ok");
    }
}
