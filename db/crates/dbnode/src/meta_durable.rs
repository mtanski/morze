//! Staged durable snapshot-and-CAS mutations for [`ShardZero`].
//!
//! Ensures splits and failover owner reassignments never mutate in-memory
//! `ShardZero` state until after the new snapshot is written and the `cnode`
//! root pointer CAS commits (or is confirmed applied).

use crate::backend::{CasOutcome, DbFsBackend, DbStorageError, LeaseFence};
use crate::meta::ShardZero;
use crate::meta_codec::{RootMetaPointer, ShardRecord, ROOT_META_LEN};
use crate::paths::{root_meta_key, shard0_snapshot_path, shard0_snapshots_dir};

impl ShardZero {
    /// Stage shard owner reassignments on a cloned snapshot, durably write and
    /// CAS-advance the `cnode` root pointer, and commit in-memory state ONLY
    /// after the CAS succeeds (or is confirmed applied).
    pub fn persist_reassignments_durable(
        &mut self,
        updates: &[(u64, u64, String, u16, u64)],
        backend: &dyn DbFsBackend,
        lease_fence: Option<&LeaseFence>,
    ) -> Result<(usize, RootMetaPointer, Option<String>), DbStorageError> {
        if updates.is_empty() {
            return Err(DbStorageError::InvalidArgument(
                "no shard reassignments provided".to_string(),
            ));
        }

        let next_gen = self
            .state
            .snapshot_gen
            .max(self.state.persisted_gen)
            .saturating_add(1);
        let mut snap = self.state.to_snapshot(next_gen);
        let mut applied_updates = Vec::with_capacity(updates.len());
        for (shard_id, new_owner, new_addr, new_lane, new_epoch) in updates {
            if let Some(rec) = snap
                .shards
                .iter_mut()
                .find(|r| r.shard_id == *shard_id && r.state == "active")
            {
                snap.latest_route_epoch = snap.latest_route_epoch.saturating_add(1);
                rec.owner_node_id = *new_owner;
                rec.owner_addr = new_addr.clone();
                rec.owner_lane = *new_lane;
                rec.host_lease_epoch = *new_epoch;
                rec.route_epoch = snap.latest_route_epoch;
                applied_updates.push(rec.clone());
            }
        }
        let changed = applied_updates.len();
        if changed == 0 {
            return Err(DbStorageError::NotFound(
                "no matching active shards for reassignment".to_string(),
            ));
        }
        let snap_bytes = snap.encode()?;
        let prev_ptr = self.state.last_persisted_ptr;
        let (ptr, superseded) =
            self.write_and_cas_snapshot(next_gen, prev_ptr, &snap_bytes, backend, lease_fence)?;
        let mut ptr_arr = [0u8; ROOT_META_LEN];
        ptr_arr.copy_from_slice(&ptr.encode());
        self.state.patch_reassignments(&applied_updates);
        if next_gen >= self.state.persisted_gen {
            self.state.snapshot_gen = self.state.snapshot_gen.max(next_gen);
            self.state.persisted_gen = next_gen;
            self.state.last_persisted_ptr = Some(ptr_arr);
        }
        Ok((changed, ptr, superseded))
    }

    /// Stage a shard split on a cloned snapshot, durably write and CAS-advance
    /// the `cnode` root pointer, and commit in-memory `ShardZero` ONLY after CAS
    /// succeeds (or is confirmed applied).
    #[allow(clippy::too_many_arguments)]
    pub fn apply_split_durable(
        &mut self,
        parent_shard_id: u64,
        left_shard_id: u64,
        right_shard_id: u64,
        split_key: Vec<u8>,
        left_manifest_gen: u64,
        right_manifest_gen: u64,
        backend: &dyn DbFsBackend,
        lease_fence: Option<&LeaseFence>,
    ) -> Result<(ShardRecord, ShardRecord, u64, RootMetaPointer, Option<String>), DbStorageError> {
        if split_key.is_empty() {
            return Err(DbStorageError::InvalidArgument(
                "split_key must not be empty".to_string(),
            ));
        }
        if left_shard_id == right_shard_id
            || left_shard_id == parent_shard_id
            || right_shard_id == parent_shard_id
        {
            return Err(DbStorageError::InvalidArgument(
                "split shard IDs (parent, left, right) must be pairwise distinct".to_string(),
            ));
        }

        let next_gen = self
            .state
            .snapshot_gen
            .max(self.state.persisted_gen)
            .saturating_add(1);
        let mut snap = self.state.to_snapshot(next_gen);
        let Some(pos) = snap.shards.iter().position(|r| r.shard_id == parent_shard_id) else {
            return Err(DbStorageError::NotFound(format!(
                "parent shard {parent_shard_id} not found"
            )));
        };
        let parent_state = snap.shards[pos].state.as_str();
        if parent_state != "active" {
            return Err(DbStorageError::InvalidArgument(format!(
                "parent shard {parent_shard_id} is not active (state='{parent_state}')"
            )));
        }
        let plow = snap.shards[pos].low_key.as_slice();
        let phigh = snap.shards[pos].high_key.as_slice();
        if (!plow.is_empty() && split_key.as_slice() <= plow)
            || (!phigh.is_empty() && split_key.as_slice() >= phigh)
        {
            return Err(DbStorageError::InvalidArgument(format!(
                "split_key out of bounds for parent shard {parent_shard_id}"
            )));
        }
        if snap
            .shards
            .iter()
            .any(|r| r.shard_id == left_shard_id || r.shard_id == right_shard_id)
        {
            return Err(DbStorageError::AlreadyExists(
                "split child shard ID already exists".to_string(),
            ));
        }
        snap.latest_route_epoch = snap.latest_route_epoch.saturating_add(1);
        let new_epoch = snap.latest_route_epoch;
        snap.shards[pos].state = "split".to_string();
        snap.shards[pos].route_epoch = new_epoch;
        let pclone = snap.shards[pos].clone();
        let left = ShardRecord {
            shard_id: left_shard_id,
            group_id: pclone.group_id,
            low_key: pclone.low_key.clone(),
            high_key: split_key.clone(),
            owner_node_id: pclone.owner_node_id,
            owner_addr: pclone.owner_addr.clone(),
            owner_lane: pclone.owner_lane,
            host_lease_epoch: pclone.host_lease_epoch,
            manifest_gen: left_manifest_gen,
            route_epoch: new_epoch,
            size_bytes: pclone.size_bytes / 2,
            state: "active".to_string(),
        };
        let right = ShardRecord {
            shard_id: right_shard_id,
            group_id: pclone.group_id,
            low_key: split_key,
            high_key: pclone.high_key,
            owner_node_id: pclone.owner_node_id,
            owner_addr: pclone.owner_addr,
            owner_lane: pclone.owner_lane,
            host_lease_epoch: pclone.host_lease_epoch,
            manifest_gen: right_manifest_gen,
            route_epoch: new_epoch,
            size_bytes: pclone.size_bytes / 2,
            state: "active".to_string(),
        };
        snap.next_shard_id = snap
            .next_shard_id
            .max(left_shard_id.max(right_shard_id).saturating_add(1));
        snap.shards.push(left.clone());
        snap.shards.push(right.clone());
        let snap_bytes = snap.encode()?;
        let prev_ptr = self.state.last_persisted_ptr;
        let (ptr, superseded) =
            self.write_and_cas_snapshot(next_gen, prev_ptr, &snap_bytes, backend, lease_fence)?;
        let mut ptr_arr = [0u8; ROOT_META_LEN];
        ptr_arr.copy_from_slice(&ptr.encode());
        self.state
            .patch_split(parent_shard_id, new_epoch, left.clone(), right.clone());
        if next_gen >= self.state.persisted_gen {
            self.state.snapshot_gen = self.state.snapshot_gen.max(next_gen);
            self.state.persisted_gen = next_gen;
            self.state.last_persisted_ptr = Some(ptr_arr);
        }
        Ok((left, right, new_epoch, ptr, superseded))
    }

    /// Leader-fenced sweep of orphaned `ShardZero` snapshots strictly older
    /// than `active_snapshot_gen.saturating_sub(1)`.
    pub fn sweep_orphan_snapshots(
        &self,
        backend: &dyn DbFsBackend,
        lease_fence: &LeaseFence,
    ) -> Result<usize, DbStorageError> {
        let root_key = root_meta_key(&self.tenant_id());
        let Some(raw) = backend.kv_get(&root_key)? else {
            return Ok(0);
        };
        let active_ptr = RootMetaPointer::decode(&raw)?;
        if active_ptr.leader_epoch > lease_fence.expected_epoch {
            return Err(DbStorageError::CasConflict(format!(
                "stale ShardZero leader epoch {} < active {}",
                lease_fence.expected_epoch, active_ptr.leader_epoch
            )));
        }
        let cutoff = active_ptr.snapshot_gen.saturating_sub(1);
        if cutoff == 0 {
            return Ok(0);
        }
        let dir = shard0_snapshots_dir(&self.tenant_id());
        let names = match backend.readdir_names(&dir) {
            Ok(n) => n,
            Err(DbStorageError::NotFound(_)) => return Ok(0),
            Err(e) => return Err(e),
        };
        let mut removed = 0usize;
        for name in names {
            let Some(hex) = name.strip_suffix(".snap") else {
                continue;
            };
            let Ok(snap_gen) = u64::from_str_radix(hex, 16) else {
                continue;
            };
            if snap_gen < cutoff {
                let path = shard0_snapshot_path(&self.tenant_id(), snap_gen);
                if backend.unlink_and_gc(&path).is_ok() {
                    removed += 1;
                }
            }
        }
        Ok(removed)
    }

    fn write_and_cas_snapshot(
        &self,
        next_gen: u64,
        prev_ptr: Option<[u8; ROOT_META_LEN]>,
        snap_bytes: &[u8],
        backend: &dyn DbFsBackend,
        lease_fence: Option<&LeaseFence>,
    ) -> Result<(RootMetaPointer, Option<String>), DbStorageError> {
        let superseded = prev_ptr
            .and_then(|raw| RootMetaPointer::decode(&raw).ok())
            .map(|p| p.snapshot_gen)
            .filter(|&g| g != 0 && g < next_gen)
            .map(|g| shard0_snapshot_path(&self.tenant_id(), g));
        let dir = shard0_snapshots_dir(&self.tenant_id());
        backend.mkdir_p(&dir)?;
        let snap_path = shard0_snapshot_path(&self.tenant_id(), next_gen);
        backend.put_file(&snap_path, snap_bytes)?;
        let new_ptr = RootMetaPointer {
            snapshot_gen: next_gen,
            leader_epoch: lease_fence.map(|f| f.expected_epoch).unwrap_or(0),
        };
        let new_ptr_bytes = new_ptr.encode();
        let root_key = root_meta_key(&self.tenant_id());
        let expected_ref = prev_ptr.as_ref().map(|p| p.as_slice());
        match backend.kv_cas(&root_key, expected_ref, &new_ptr_bytes, lease_fence) {
            CasOutcome::Committed => Ok((new_ptr, superseded)),
            CasOutcome::Rejected => {
                let _ = backend.unlink_and_gc(&snap_path);
                Err(DbStorageError::CasConflict(format!(
                    "shard0 root CAS rejected for snapshot_gen {next_gen}"
                )))
            }
            CasOutcome::Ambiguous(msg) => match backend.kv_get(&root_key) {
                Ok(Some(raw)) => match RootMetaPointer::decode(&raw) {
                    Ok(cur) if cur == new_ptr => Ok((cur, superseded)),
                    Ok(cur) if cur.snapshot_gen < next_gen => {
                        let _ = backend.unlink_and_gc(&snap_path);
                        Err(DbStorageError::Ambiguous(format!(
                            "shard0 root CAS did not apply for gen {next_gen}: {msg}"
                        )))
                    }
                    Ok(cur) => Err(DbStorageError::Ambiguous(format!(
                        "shard0 root CAS ambiguous at gen {}: {msg}",
                        cur.snapshot_gen
                    ))),
                    Err(_) => Err(DbStorageError::Ambiguous(format!(
                        "shard0 root CAS ambiguous and pointer corrupt: {msg}"
                    ))),
                },
                Ok(None) => {
                    let _ = backend.unlink_and_gc(&snap_path);
                    Err(DbStorageError::Ambiguous(format!(
                        "shard0 root CAS did not apply (pointer absent): {msg}"
                    )))
                }
                Err(_) => Err(DbStorageError::Ambiguous(format!(
                    "shard0 root CAS ambiguous and re-read failed: {msg}"
                ))),
            },
        }
    }
}
