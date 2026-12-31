//! Generic Raft-replicated KV store, leases, and atomic CAS transactions.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::capnp_codec::{MAX_KV_ENTRIES, MAX_LEASES};
use crate::map::{MapError, NodeId};

/// A versioned key-value entry stored in `CnodeState::kv`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvEntry {
    pub value: Vec<u8>,
    pub version: u64,
    #[serde(default)]
    pub lease_key: Option<String>,
}

/// A Raft-replicated lease record stored in `CnodeState::leases`.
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
///   without bumping `next_lease_epoch`, `lease_epoch`, or `map_epoch`.
/// - If held by another node and not expired, returns `Err(MapError::LeaseHeld { .. })`.
/// - If unheld or expired, allocates a globally monotonic epoch from `next_lease_epoch`
///   via `checked_add(1)`, sets `owner = Some(owner)` and `lease_until_ms`, and returns `Ok(true)`.
pub fn acquire_lease(
    leases: &mut BTreeMap<String, LeaseRecord>,
    next_lease_epoch: &mut u64,
    key: String,
    owner: NodeId,
    lease_until_ms: u64,
    now_ms: u64,
) -> Result<bool, MapError> {
    acquire_lease_with_cap(
        leases,
        next_lease_epoch,
        key,
        owner,
        lease_until_ms,
        now_ms,
        MAX_LEASES,
    )
}

pub(crate) fn acquire_lease_with_cap(
    leases: &mut BTreeMap<String, LeaseRecord>,
    next_lease_epoch: &mut u64,
    key: String,
    owner: NodeId,
    lease_until_ms: u64,
    now_ms: u64,
    max_leases: usize,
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
        let epoch = alloc_monotonic_id(next_lease_epoch, "lease epoch")?;
        rec.lease_epoch = epoch;
        rec.owner = Some(owner);
        rec.lease_until_ms = lease_until_ms;
        return Ok(true);
    }

    if leases.len() >= max_leases {
        return Err(MapError::TxnFailed(format!(
            "lease table full (limit {max_leases})"
        )));
    }
    let epoch = alloc_monotonic_id(next_lease_epoch, "lease epoch")?;
    leases.insert(
        key.clone(),
        LeaseRecord {
            key,
            owner: Some(owner),
            lease_epoch: epoch,
            lease_until_ms,
        },
    );
    Ok(true)
}

/// Atomically renew an active lease held by `owner` at `expected_epoch`.
///
/// Extends `lease_until_ms` to `rec.lease_until_ms.max(lease_until_ms)` without
/// modifying `lease_epoch` or `next_lease_epoch`, returning `Ok(false)`.
/// Rejects expired, missing, or mismatched owner/epoch leases with
/// `Err(MapError::TxnFailed(..))` without mutating state.
pub fn renew_lease(
    leases: &mut BTreeMap<String, LeaseRecord>,
    key: String,
    owner: NodeId,
    expected_epoch: u64,
    lease_until_ms: u64,
    now_ms: u64,
) -> Result<bool, MapError> {
    if lease_until_ms <= now_ms {
        return Err(MapError::TxnFailed(format!(
            "lease_until_ms ({lease_until_ms}) must be > now_ms ({now_ms})"
        )));
    }
    let Some(rec) = leases.get_mut(&key) else {
        return Err(MapError::TxnFailed(format!("lease {key:?} does not exist")));
    };
    if rec.owner != Some(owner) || rec.lease_epoch != expected_epoch {
        return Err(MapError::TxnFailed(format!(
            "lease {key:?} owner/epoch mismatch: actual owner={:?} epoch={}, expected owner={owner} epoch={expected_epoch}",
            rec.owner, rec.lease_epoch
        )));
    }
    if rec.lease_until_ms <= now_ms {
        return Err(MapError::TxnFailed(format!(
            "lease {key:?} expired at {} (now_ms={now_ms})",
            rec.lease_until_ms
        )));
    }
    rec.lease_until_ms = rec.lease_until_ms.max(lease_until_ms);
    Ok(false)
}

fn alloc_monotonic_id(counter: &mut u64, label: &str) -> Result<u64, MapError> {
    let id = *counter;
    let next = id
        .checked_add(1)
        .ok_or_else(|| MapError::TxnFailed(format!("{label} exhausted")))?;
    *counter = next;
    Ok(id)
}

/// Atomically check all `compares` and, if they all pass, apply all `ops`.
///
/// Allocates globally monotonic KV versions from `next_kv_version` so
/// `Delete` followed by `Put` never rewinds a key's version.
/// Returns `Ok(true)` if any op changed state, or `Err(MapError::TxnFailed(..))`
/// without mutating state if any compare fails or an admission cap/counter limit is hit.
pub fn kv_txn(
    kv: &mut BTreeMap<String, KvEntry>,
    next_kv_version: &mut u64,
    leases: &BTreeMap<String, LeaseRecord>,
    compares: Vec<KvCompare>,
    ops: Vec<KvOp>,
    now_ms: u64,
) -> Result<bool, MapError> {
    kv_txn_with_cap(
        kv,
        next_kv_version,
        leases,
        compares,
        ops,
        now_ms,
        MAX_KV_ENTRIES,
    )
}

pub(crate) fn kv_txn_with_cap(
    kv: &mut BTreeMap<String, KvEntry>,
    next_kv_version: &mut u64,
    leases: &BTreeMap<String, LeaseRecord>,
    compares: Vec<KvCompare>,
    ops: Vec<KvOp>,
    now_ms: u64,
    max_kv_entries: usize,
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

    // Pre-validate admission caps and monotonic version headroom before mutating.
    let mut simulated_len = kv.len();
    let mut touched: BTreeMap<&str, bool> = BTreeMap::new();
    let mut put_count: u64 = 0;
    for op in &ops {
        match op {
            KvOp::Put { key, .. } => {
                let exists = *touched
                    .entry(key.as_str())
                    .or_insert_with(|| kv.contains_key(key));
                if !exists {
                    if simulated_len >= max_kv_entries {
                        return Err(MapError::TxnFailed(format!(
                            "kv store full (limit {max_kv_entries})"
                        )));
                    }
                    simulated_len += 1;
                    touched.insert(key.as_str(), true);
                }
                put_count = put_count
                    .checked_add(1)
                    .ok_or_else(|| MapError::TxnFailed("kv version counter overflow".to_string()))?;
            }
            KvOp::Delete { key } => {
                let exists = *touched
                    .entry(key.as_str())
                    .or_insert_with(|| kv.contains_key(key));
                if exists {
                    simulated_len = simulated_len.saturating_sub(1);
                    touched.insert(key.as_str(), false);
                }
            }
        }
    }
    if next_kv_version.checked_add(put_count).is_none() {
        return Err(MapError::TxnFailed("kv version exhausted".to_string()));
    }

    let mut changed = false;
    for op in ops {
        match op {
            KvOp::Put {
                key,
                value,
                lease_key,
            } => {
                let version = alloc_monotonic_id(next_kv_version, "kv version")?;
                kv.insert(
                    key,
                    KvEntry {
                        value,
                        version,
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

/// Remove any lease whose `owner` is absent or whose `lease_until_ms <= now_ms`.
///
/// Global epoch monotonicity is preserved by `CnodeState::next_lease_epoch`,
/// keeping the live lease table and Raft snapshots bounded to active leases.
pub fn expire_leases(leases: &mut BTreeMap<String, LeaseRecord>, now_ms: u64) -> bool {
    let before = leases.len();
    leases.retain(|_, rec| rec.owner.is_some() && rec.lease_until_ms > now_ms);
    leases.len() != before
}

/// Explicitly remove a lease if it is currently held by `owner` at `lease_epoch`.
///
/// Global epoch monotonicity is preserved by `CnodeState::next_lease_epoch`;
/// repeated calls are idempotent.
pub fn release_lease(
    leases: &mut BTreeMap<String, LeaseRecord>,
    key: &str,
    owner: NodeId,
    lease_epoch: u64,
) -> bool {
    if let Some(rec) = leases.get(key) {
        if rec.owner == Some(owner) && rec.lease_epoch == lease_epoch {
            leases.remove(key);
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
                ttl_ms: 0,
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
                ttl_ms: 0,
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
                ttl_ms: 0,
            })
            .unwrap();
        assert_eq!(e_renew, 0);
        assert_eq!(map.leases["shard/0"].lease_epoch, 1);
        assert_eq!(map.leases["shard/0"].lease_until_ms, 1500);

        // Expire lease: record is removed (no tombstone), next_lease_epoch stays 2, map_epoch stays 0.
        let e_exp = map
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 1500,
                down_out_grace_ms: 0,
            })
            .unwrap();
        assert_eq!(e_exp, 0);
        assert!(!map.leases.contains_key("shard/0"));
        assert_eq!(map.next_lease_epoch, 2);

        // Expiring again is a no-op.
        let e_exp2 = map
            .apply(CnodeCommand::ExpireLeases {
                now_ms: 2000,
                down_out_grace_ms: 0,
            })
            .unwrap();
        assert_eq!(e_exp2, 0);

        // Node 20 takes over -> lease_epoch increments monotonically to 2.
        let e_take = map
            .apply(CnodeCommand::AcquireLease {
                key: "shard/0".to_string(),
                owner: 20,
                lease_until_ms: 3000,
                now_ms: 2000,
                ttl_ms: 0,
            })
            .unwrap();
        assert_eq!(e_take, 0);
        assert_eq!(map.leases["shard/0"].owner, Some(20));
        assert_eq!(map.leases["shard/0"].lease_epoch, 2);

        // ReleaseLease removes record, preserves next_lease_epoch, and does not bump map_epoch.
        let e_rel = map
            .apply(CnodeCommand::ReleaseLease {
                key: "shard/0".to_string(),
                owner: 20,
                lease_epoch: 2,
            })
            .unwrap();
        assert_eq!(e_rel, 0);
        assert!(!map.leases.contains_key("shard/0"));
        assert_eq!(map.next_lease_epoch, 3);

        // Re-acquiring after release allocates strictly higher epoch 3.
        map.apply(CnodeCommand::AcquireLease {
            key: "shard/0".to_string(),
            owner: 10,
            lease_until_ms: 4000,
            now_ms: 2500,
            ttl_ms: 0,
        })
        .unwrap();
        assert_eq!(map.leases["shard/0"].owner, Some(10));
        assert_eq!(map.leases["shard/0"].lease_epoch, 3);
    }

    #[test]
    fn zombie_cas_rejected_by_lease_epoch_eq() {
        let mut map = CnodeState::new(7);
        map.apply(CnodeCommand::AcquireLease {
            key: "lock/a".to_string(),
            owner: 1,
            lease_until_ms: 1000,
            now_ms: 0,
            ttl_ms: 0,
        })
        .unwrap();
        map.apply(CnodeCommand::ExpireLeases {
            now_ms: 1000,
            down_out_grace_ms: 0,
        })
        .unwrap();
        map.apply(CnodeCommand::AcquireLease {
            key: "lock/a".to_string(),
            owner: 2,
            lease_until_ms: 2000,
            now_ms: 1000,
            ttl_ms: 0,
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
                now_ms: 0,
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
            now_ms: 0,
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
            now_ms: 0,
        })
        .unwrap();
        assert_eq!(map.kv["k1"].version, 1);
        assert_eq!(map.kv["k2"].version, 2);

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
                now_ms: 0,
            })
            .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert_eq!(map.kv["k1"].value, b"v1");
        assert_eq!(map.kv["k1"].version, 1);
        assert!(map.kv.contains_key("k2"));

        // Matching compare applies both Put (global version 3) and Delete atomically.
        map.apply(CnodeCommand::KvTxn {
            compares: vec![
                KvCompare::Exists("k1".to_string()),
                KvCompare::VersionEq {
                    key: "k2".to_string(),
                    version: 2,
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
            now_ms: 0,
        })
        .unwrap();
        assert_eq!(map.kv["k1"].value, b"v1-new");
        assert_eq!(map.kv["k1"].version, 3);
        assert!(!map.kv.contains_key("k2"));
    }

    #[test]
    fn json_defaults_kv_and_leases() {
        let json = br#"{
            "map": {
                "cluster_uuid": 123,
                "map_epoch": 5,
                "nodes": {},
                "pools": {},
                "acting_overrides": []
            }
        }"#;
        let decoded: CnodeState = serde_json::from_slice(json).unwrap();
        assert_eq!(decoded.map.cluster_uuid, 123);
        assert_eq!(decoded.map.map_epoch, 5);
        assert!(decoded.kv.is_empty());
        assert!(decoded.leases.is_empty());
        assert_eq!(decoded.next_lease_epoch, 1);
        assert_eq!(decoded.next_kv_version, 1);
    }

    #[test]
    fn kv_txn_rejects_expired_lease_even_before_expire_leases_runs() {
        let mut kv = BTreeMap::new();
        let mut next_kv_version = 1;
        let mut leases = BTreeMap::new();
        let mut next_lease_epoch = 1;
        acquire_lease(
            &mut leases,
            &mut next_lease_epoch,
            "lock/exp".to_string(),
            1,
            1000,
            100,
        )
        .unwrap();

        // Active at now_ms = 999 succeeds.
        let ok = kv_txn(
            &mut kv,
            &mut next_kv_version,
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
            &mut next_kv_version,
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

    #[test]
    fn delete_and_put_advances_global_version_and_blocks_old_cas() {
        let mut state = CnodeState::new(11);
        state
            .apply(CnodeCommand::KvTxn {
                compares: vec![],
                ops: vec![KvOp::Put {
                    key: "k/aba".to_string(),
                    value: b"v1".to_vec(),
                    lease_key: None,
                }],
                now_ms: 0,
            })
            .unwrap();
        let old_ver = state.kv["k/aba"].version;
        assert_eq!(old_ver, 1);

        state
            .apply(CnodeCommand::KvTxn {
                compares: vec![KvCompare::VersionEq {
                    key: "k/aba".to_string(),
                    version: old_ver,
                }],
                ops: vec![KvOp::Delete {
                    key: "k/aba".to_string(),
                }],
                now_ms: 0,
            })
            .unwrap();
        assert!(!state.kv.contains_key("k/aba"));

        state
            .apply(CnodeCommand::KvTxn {
                compares: vec![KvCompare::NotExists("k/aba".to_string())],
                ops: vec![KvOp::Put {
                    key: "k/aba".to_string(),
                    value: b"v2".to_vec(),
                    lease_key: None,
                }],
                now_ms: 0,
            })
            .unwrap();
        let new_ver = state.kv["k/aba"].version;
        assert!(
            new_ver > old_ver,
            "Delete+Put must not rewind version: old={old_ver}, new={new_ver}"
        );
        assert_eq!(new_ver, 2);

        let err = state
            .apply(CnodeCommand::KvTxn {
                compares: vec![KvCompare::VersionEq {
                    key: "k/aba".to_string(),
                    version: old_ver,
                }],
                ops: vec![KvOp::Put {
                    key: "k/aba".to_string(),
                    value: b"stale".to_vec(),
                    lease_key: None,
                }],
                now_ms: 0,
            })
            .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert_eq!(state.kv["k/aba"].value, b"v2");
    }

    #[test]
    fn admission_caps_and_counter_exhaustion_reject_atomically() {
        let mut leases = BTreeMap::new();
        let mut next_epoch = 1;
        acquire_lease_with_cap(
            &mut leases,
            &mut next_epoch,
            "l/1".to_string(),
            1,
            1000,
            100,
            2,
        )
        .unwrap();
        acquire_lease_with_cap(
            &mut leases,
            &mut next_epoch,
            "l/2".to_string(),
            2,
            1000,
            100,
            2,
        )
        .unwrap();

        // New key rejected at cap; epoch unchanged.
        let err = acquire_lease_with_cap(
            &mut leases,
            &mut next_epoch,
            "l/3".to_string(),
            3,
            1000,
            100,
            2,
        )
        .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert_eq!(leases.len(), 2);
        assert_eq!(next_epoch, 3);

        // Renewing an existing lease at cap still succeeds.
        assert!(!acquire_lease_with_cap(
            &mut leases,
            &mut next_epoch,
            "l/1".to_string(),
            1,
            2000,
            500,
            2,
        )
        .unwrap());

        // Releasing frees a slot and lets a new lease acquire with strictly higher epoch.
        assert!(release_lease(&mut leases, "l/2", 2, 2));
        assert_eq!(leases.len(), 1);
        assert!(acquire_lease_with_cap(
            &mut leases,
            &mut next_epoch,
            "l/3".to_string(),
            3,
            2000,
            500,
            2,
        )
        .unwrap());
        assert_eq!(leases["l/3"].lease_epoch, 3);

        // Counter exhaustion fails cleanly without mutating leases.
        let mut exhausted_epoch = u64::MAX;
        let err = acquire_lease_with_cap(
            &mut leases,
            &mut exhausted_epoch,
            "l/4".to_string(),
            4,
            2000,
            500,
            4,
        )
        .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert!(!leases.contains_key("l/4"));
        assert_eq!(exhausted_epoch, u64::MAX);

        // KV cap rejects multi-op txn atomically without mutating first op.
        let mut kv = BTreeMap::new();
        let mut next_ver = 1;
        kv_txn_with_cap(
            &mut kv,
            &mut next_ver,
            &leases,
            vec![],
            vec![KvOp::Put {
                key: "a".to_string(),
                value: b"1".to_vec(),
                lease_key: None,
            }],
            500,
            2,
        )
        .unwrap();
        let err = kv_txn_with_cap(
            &mut kv,
            &mut next_ver,
            &leases,
            vec![],
            vec![
                KvOp::Put {
                    key: "b".to_string(),
                    value: b"2".to_vec(),
                    lease_key: None,
                },
                KvOp::Put {
                    key: "c".to_string(),
                    value: b"3".to_vec(),
                    lease_key: None,
                },
            ],
            500,
            2,
        )
        .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert_eq!(kv.len(), 1);
        assert_eq!(next_ver, 2);

        // KV version exhaustion rejects atomically without mutating state.
        let mut exhausted_ver = u64::MAX;
        let err = kv_txn_with_cap(
            &mut kv,
            &mut exhausted_ver,
            &leases,
            vec![],
            vec![KvOp::Put {
                key: "a".to_string(),
                value: b"new".to_vec(),
                lease_key: None,
            }],
            500,
            2,
        )
        .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert_eq!(kv["a"].value, b"1");
        assert_eq!(exhausted_ver, u64::MAX);
    }

    #[test]
    fn state_apply_kv_txn_uses_command_now_ms() {
        let mut state = CnodeState::new(77);
        state
            .apply(CnodeCommand::AcquireLease {
                key: "lock/ts".to_string(),
                owner: 5,
                lease_until_ms: 1000,
                now_ms: 100,
                ttl_ms: 0,
            })
            .unwrap();

        // Active at now_ms = 999 succeeds.
        state
            .apply(CnodeCommand::KvTxn {
                compares: vec![KvCompare::LeaseEpochEq {
                    lease_key: "lock/ts".to_string(),
                    epoch: 1,
                }],
                ops: vec![KvOp::Put {
                    key: "k/ts".to_string(),
                    value: b"ok".to_vec(),
                    lease_key: Some("lock/ts".to_string()),
                }],
                now_ms: 999,
            })
            .unwrap();
        assert_eq!(state.kv["k/ts"].value, b"ok");

        // Expired at now_ms = 1000 fails without mutation.
        let err = state
            .apply(CnodeCommand::KvTxn {
                compares: vec![KvCompare::LeaseEpochEq {
                    lease_key: "lock/ts".to_string(),
                    epoch: 1,
                }],
                ops: vec![KvOp::Put {
                    key: "k/ts".to_string(),
                    value: b"stale".to_vec(),
                    lease_key: Some("lock/ts".to_string()),
                }],
                now_ms: 1000,
            })
            .unwrap_err();
        assert!(matches!(err, MapError::TxnFailed(_)));
        assert_eq!(state.kv["k/ts"].value, b"ok");
    }

    #[test]
    fn renew_lease_atomic_checks_and_preserves_epoch() {
        let mut state = CnodeState::new(88);
        state
            .apply(CnodeCommand::AcquireLease {
                key: "lock/r".to_string(),
                owner: 10,
                lease_until_ms: 1000,
                now_ms: 100,
                ttl_ms: 0,
            })
            .unwrap();
        assert_eq!(state.leases["lock/r"].lease_epoch, 1);
        assert_eq!(state.next_lease_epoch, 2);

        // Active + matching owner/epoch extends lease_until_ms without bumping epoch.
        state
            .apply(CnodeCommand::RenewLease {
                key: "lock/r".to_string(),
                owner: 10,
                expected_epoch: 1,
                lease_until_ms: 2000,
                now_ms: 500,
                ttl_ms: 0,
            })
            .unwrap();
        assert_eq!(state.leases["lock/r"].lease_epoch, 1);
        assert_eq!(state.leases["lock/r"].lease_until_ms, 2000);
        assert_eq!(state.next_lease_epoch, 2);

        // Shorter lease_until_ms never shrinks an existing lease.
        state
            .apply(CnodeCommand::RenewLease {
                key: "lock/r".to_string(),
                owner: 10,
                expected_epoch: 1,
                lease_until_ms: 1500,
                now_ms: 500,
                ttl_ms: 0,
            })
            .unwrap();
        assert_eq!(state.leases["lock/r"].lease_until_ms, 2000);

        // Missing key, mismatched owner, mismatched epoch, non-future deadline, and expired lease all fail
        // without mutating lease_epoch, lease_until_ms, or next_lease_epoch.
        for bad in [
            CnodeCommand::RenewLease {
                key: "lock/missing".to_string(),
                owner: 10,
                expected_epoch: 1,
                lease_until_ms: 3000,
                now_ms: 500,
                ttl_ms: 0,
            },
            CnodeCommand::RenewLease {
                key: "lock/r".to_string(),
                owner: 99,
                expected_epoch: 1,
                lease_until_ms: 3000,
                now_ms: 500,
                ttl_ms: 0,
            },
            CnodeCommand::RenewLease {
                key: "lock/r".to_string(),
                owner: 10,
                expected_epoch: 2,
                lease_until_ms: 3000,
                now_ms: 500,
                ttl_ms: 0,
            },
            CnodeCommand::RenewLease {
                key: "lock/r".to_string(),
                owner: 10,
                expected_epoch: 1,
                lease_until_ms: 500,
                now_ms: 500,
                ttl_ms: 0,
            },
            CnodeCommand::RenewLease {
                key: "lock/r".to_string(),
                owner: 10,
                expected_epoch: 1,
                lease_until_ms: 3000,
                now_ms: 2000,
                ttl_ms: 0,
            },
        ] {
            let err = state.apply(bad).unwrap_err();
            assert!(matches!(err, MapError::TxnFailed(_)));
            assert_eq!(state.leases["lock/r"].owner, Some(10));
            assert_eq!(state.leases["lock/r"].lease_epoch, 1);
            assert_eq!(state.leases["lock/r"].lease_until_ms, 2000);
            assert_eq!(state.next_lease_epoch, 2);
        }
    }
}
