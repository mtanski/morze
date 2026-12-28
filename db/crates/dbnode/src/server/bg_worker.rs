//! Background worker helpers: compaction, auto-split, outbox delivery, GC,
//! temp pins, failover lease reconciliation, and lane control ring queues.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::SyncSender;
use std::sync::Arc;
use std::time::{Duration, Instant};

use laneio::LaneWaker;
use morze_logging::{TAG_COMPACT, TAG_GC, TAG_OUTBOX, TAG_SEAL, TAG_SPLIT};
use morze_lsm::{LsmConfig, LsmEngine, LsmManifest, LsmScan};
use morzedb_proto::{
    decode_response, encode_request_envelope, ErrorCode, OutboxEntry, RequestEnvelope, RpcRequest,
    RpcResponse, MAX_FRAME_BYTES,
};
use rtrb::Producer;

use crate::cleanup::{
    defer_compaction_release, discard_staged_compaction, pick_split_key, stage_compaction_job,
    PendingManifestGc,
};
use crate::cluster::{now_ms, ClusterMetaStore, LeaseStatus};
use crate::lane::{BgJob, BgOffloadResp, LaneControl};
use crate::meta::{ShardRecord, ShardZero};
use crate::outbox::TempPinTable;

use super::AUTO_SPLIT_RETRY_BACKOFF;

pub(super) fn reconcile_dead_leases_with(
    my_id: u64,
    my_addr: &str,
    lanes: usize,
    lease_ttl_ms: u64,
    cluster_store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    lease_status: &LeaseStatus,
) -> Result<Vec<ShardRecord>, String> {
    if !lease_status.is_valid() {
        return Err("cannot reconcile dead leases: local host lease invalid".to_string());
    }
    let lane_count = lanes.max(1);
    let mut last_err = None;

    'retry: for _attempt in 0..4 {
        if !lease_status.is_valid() {
            return Err("cannot reconcile dead leases: local host lease invalid".to_string());
        }
        shard_zero.reload_from_store(cluster_store)?;
        let now = now_ms();
        let active_leases = cluster_store.list_leases(now)?;
        let live_nodes: BTreeSet<u64> = active_leases.into_iter().map(|(nid, ..)| nid).collect();

        let mut claim_epoch = lease_status.fencing_epoch().max(lease_status.epoch());

        let all_shards: Vec<ShardRecord> = shard_zero
            .all_shard_ids()
            .into_iter()
            .filter_map(|sid| shard_zero.get_shard(sid))
            .collect();

        let mut dead_nodes = BTreeSet::new();
        for rec in &all_shards {
            if rec.state != "split"
                && rec.owner_node_id != my_id
                && !live_nodes.contains(&rec.owner_node_id)
            {
                dead_nodes.insert(rec.owner_node_id);
            }
        }
        if dead_nodes.is_empty() {
            return Ok(Vec::new());
        }

        if shard_zero.leader_lease_epoch().is_none() {
            shard_zero.try_acquire_shard0_lease(cluster_store, my_id, my_addr, lease_ttl_ms)?;
        }

        let mut claimed_all = Vec::new();
        for dead_id in dead_nodes {
            let max_dead_shard_epoch = all_shards
                .iter()
                .filter(|r| r.state != "split" && r.owner_node_id == dead_id)
                .map(|r| r.host_lease_epoch)
                .max()
                .unwrap_or(0);

            if claim_epoch <= max_dead_shard_epoch {
                for _ in 0..16 {
                    let minted = cluster_store.next_cluster_epoch()?;
                    claim_epoch = claim_epoch.max(minted);
                    if claim_epoch > max_dead_shard_epoch {
                        break;
                    }
                }
                if claim_epoch <= max_dead_shard_epoch {
                    return Err(format!(
                        "failed to mint fencing epoch > {max_dead_shard_epoch} for dead node {dead_id}"
                    ));
                }
                if lease_status.was_lost() {
                    return Err(
                        "cannot reconcile dead leases: local host lease lost while minting epoch"
                            .to_string(),
                    );
                }
                lease_status.advance_epoch(claim_epoch);
            }

            // Fence stale writers by sealing all active manifest, log manifest,
            // and active/unsealed morze-log segment chunks BEFORE claiming ownership.
            for rec in all_shards
                .iter()
                .filter(|r| r.state != "split" && r.owner_node_id == dead_id)
            {
                let lm_cid = if rec.log_manifest_chunk_id != 0 {
                    rec.log_manifest_chunk_id
                } else {
                    shard_zero
                        .log_manifest_store()
                        .get(rec.shard_id)
                        .map(|p| p.chunk_id)
                        .unwrap_or(0)
                };
                for &cid in &[rec.manifest_chunk_id, lm_cid] {
                    if cid == 0 {
                        continue;
                    }
                    if let Err(e) = cluster_store.seal_chunk_opt(cid, claim_epoch) {
                        return Err(format!(
                            "failed to seal chunk {cid:#x} for dead node {dead_id} shard {}: {e}",
                            rec.shard_id
                        ));
                    }
                }
                if lm_cid != 0 {
                    match cluster_store.get_chunk(lm_cid) {
                        Ok(Some(bytes)) => {
                            let log_manifest = morze_log::decode_manifest(&bytes).map_err(|e| {
                                format!(
                                    "failed to decode log manifest chunk {lm_cid:#x} for dead node {dead_id} shard {}: {e}",
                                    rec.shard_id
                                )
                            })?;
                            for seg in log_manifest.segments {
                                if seg.chunk_id == 0 {
                                    continue;
                                }
                                if let Err(e) =
                                    cluster_store.seal_chunk_opt(seg.chunk_id, claim_epoch)
                                {
                                    return Err(format!(
                                        "failed to seal wal segment {:#x} for dead node {dead_id} shard {}: {e}",
                                        seg.chunk_id, rec.shard_id
                                    ));
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(e) => {
                            return Err(format!(
                                "failed to read log manifest chunk {lm_cid:#x} for dead node {dead_id} shard {}: {e}",
                                rec.shard_id
                            ));
                        }
                    }
                }
            }

            if !lease_status.is_valid() {
                return Err(
                    "cannot claim orphaned shards: local host lease lost during seal".to_string(),
                );
            }

            match shard_zero.claim_orphaned_shards_durable(
                dead_id,
                my_id,
                my_addr,
                lane_count,
                claim_epoch,
                cluster_store,
            ) {
                Ok(claimed) => claimed_all.extend(claimed),
                Err(e) if e.contains("CAS failed: lost root pointer race") => {
                    let _ = shard_zero.reload_from_store(cluster_store);
                    last_err = Some(e);
                    continue 'retry;
                }
                Err(e) => return Err(e),
            }
        }
        return Ok(claimed_all);
    }
    Err(last_err.unwrap_or_else(|| "shard 0 snapshot CAS failed after retries".to_string()))
}

pub(super) fn load_persisted_pins(
    store: &dyn ClusterMetaStore,
    pins_chunk_id: u128,
) -> Result<TempPinTable, String> {
    match store.get_chunk(pins_chunk_id)? {
        Some(bytes) => TempPinTable::deserialize(&bytes).map_err(|e| {
            format!("corrupt persisted temp pin table at chunk {pins_chunk_id:#x}: {e}")
        }),
        None => Ok(TempPinTable::new()),
    }
}

pub(super) fn persist_pins(
    store: &dyn ClusterMetaStore,
    pins_chunk_id: u128,
    pins: &TempPinTable,
) -> Result<(), String> {
    store.put_chunk(pins_chunk_id, pins.serialize())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn process_temp_pin(
    pins_chunk_id: u128,
    target_hash: Vec<u8>,
    expires_at_ms: u64,
    store: &dyn ClusterMetaStore,
    temp_pins: &mut TempPinTable,
    pins_dirty: &mut bool,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) -> Result<u64, String> {
    let now = now_ms();
    if let Err(e) = temp_pins.pin_until(target_hash, expires_at_ms, now) {
        logger.warn(ts_us, TAG_GC, 0, 0, ErrorCode::Overloaded as i64, 0, &e);
        return Err(format!("overloaded: {e}"));
    }
    *pins_dirty = true;
    if let Err(e) = persist_pins(store, pins_chunk_id, temp_pins) {
        logger.warn(ts_us, TAG_GC, 0, 0, ErrorCode::IoError as i64, 0, &e);
        Err(format!("io: {e}"))
    } else {
        *pins_dirty = false;
        Ok(expires_at_ms)
    }
}

pub(super) fn drain_gc_with_pins(
    pending_gc: &mut PendingManifestGc,
    store: &dyn ClusterMetaStore,
    temp_pins: &mut TempPinTable,
    pins_dirty: &mut bool,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) {
    let now = now_ms();
    if temp_pins.reap_expired(now) > 0 {
        *pins_dirty = true;
    }
    match pending_gc.drain_ready_checked(now, store, |chunk_id, ts| {
        temp_pins.is_pinned(&chunk_id.to_le_bytes(), ts)
    }) {
        Ok(deleted) => {
            if !deleted.is_empty() {
                logger.debug(
                    ts_us,
                    TAG_GC,
                    0,
                    0,
                    deleted.len() as i64,
                    0,
                    "gc deleted obsolete manifest chunks",
                );
            }
        }
        Err(e) => {
            logger.warn(ts_us, TAG_GC, 0, 0, ErrorCode::IoError as i64, 0, &e);
        }
    }
}

pub(super) fn flush_pending_ctrl(
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
) -> bool {
    let mut progressed = false;
    for (idx, q) in pending_ctrl.iter_mut().enumerate() {
        let Some(tx) = lane_ctrl_txs.get_mut(idx) else {
            continue;
        };
        let mut pushed_any = false;
        while let Some(ctrl) = q.pop_front() {
            match tx.push(ctrl) {
                Ok(()) => {
                    progressed = true;
                    pushed_any = true;
                }
                Err(rtrb::PushError::Full(c)) => {
                    q.push_front(c);
                    break;
                }
            }
        }
        if pushed_any {
            if let Some(waker) = lane_wakers.get(idx) {
                waker.wake();
            }
        }
    }
    progressed
}

pub(super) fn push_lane_ctrl(
    lane_idx: usize,
    ctrl: LaneControl,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
) -> bool {
    let Some(tx) = lane_ctrl_txs.get_mut(lane_idx) else {
        return false;
    };
    let Some(q) = pending_ctrl.get_mut(lane_idx) else {
        let ok = tx.push(ctrl).is_ok();
        if ok {
            if let Some(waker) = lane_wakers.get(lane_idx) {
                waker.wake();
            }
        }
        return ok;
    };
    let mut pushed_any = false;
    while let Some(front) = q.pop_front() {
        if let Err(rtrb::PushError::Full(c)) = tx.push(front) {
            q.push_front(c);
            q.push_back(ctrl);
            if pushed_any {
                if let Some(waker) = lane_wakers.get(lane_idx) {
                    waker.wake();
                }
            }
            return true;
        }
        pushed_any = true;
    }
    let result = match tx.push(ctrl) {
        Ok(()) => {
            pushed_any = true;
            true
        }
        Err(rtrb::PushError::Full(c)) => {
            q.push_back(c);
            true
        }
    };
    if pushed_any {
        if let Some(waker) = lane_wakers.get(lane_idx) {
            waker.wake();
        }
    }
    result
}

pub(super) fn flush_pending_offload_resps(
    resp_txs: &mut [Producer<BgOffloadResp>],
    pending_resps: &mut [VecDeque<BgOffloadResp>],
    lane_wakers: &[Arc<LaneWaker>],
) -> bool {
    let mut progressed = false;
    for (idx, q) in pending_resps.iter_mut().enumerate() {
        let Some(tx) = resp_txs.get_mut(idx) else {
            continue;
        };
        let mut pushed_any = false;
        while let Some(resp) = q.pop_front() {
            match tx.push(resp) {
                Ok(()) => {
                    progressed = true;
                    pushed_any = true;
                }
                Err(rtrb::PushError::Full(r)) => {
                    q.push_front(r);
                    break;
                }
            }
        }
        if pushed_any {
            if let Some(waker) = lane_wakers.get(idx) {
                waker.wake();
            }
        }
    }
    progressed
}

pub(super) fn push_offload_resp(
    lane_idx: usize,
    resp: BgOffloadResp,
    resp_txs: &mut [Producer<BgOffloadResp>],
    pending_resps: &mut [VecDeque<BgOffloadResp>],
    lane_wakers: &[Arc<LaneWaker>],
) {
    let Some(tx) = resp_txs.get_mut(lane_idx) else {
        return;
    };
    let Some(q) = pending_resps.get_mut(lane_idx) else {
        if tx.push(resp).is_ok() {
            if let Some(waker) = lane_wakers.get(lane_idx) {
                waker.wake();
            }
        }
        return;
    };
    let mut pushed_any = false;
    while let Some(front) = q.pop_front() {
        if let Err(rtrb::PushError::Full(r)) = tx.push(front) {
            q.push_front(r);
            q.push_back(resp);
            if pushed_any {
                if let Some(waker) = lane_wakers.get(lane_idx) {
                    waker.wake();
                }
            }
            return;
        }
        pushed_any = true;
    }
    match tx.push(resp) {
        Ok(()) => pushed_any = true,
        Err(rtrb::PushError::Full(r)) => {
            q.push_back(r);
        }
    }
    if pushed_any {
        if let Some(waker) = lane_wakers.get(lane_idx) {
            waker.wake();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_bg_compact(
    node_id: u64,
    lanes: usize,
    shard_id: u64,
    cf_id: Option<u32>,
    force_rewrite_clamped: bool,
    lsm_cfg: &LsmConfig,
    shard_zero: &ShardZero,
    bg_next_sst_chunk_id: &mut u128,
    bg_next_manifest_chunk_id: &mut u128,
    shard_zero_dirty: &mut bool,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
    pending_gc: &mut PendingManifestGc,
    pending_durable_gc: &mut Vec<u128>,
    store: &dyn ClusterMetaStore,
    raw_store: &dyn ClusterMetaStore,
    temp_pins: &TempPinTable,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) {
    // A follower must not compact and delete chunks whose manifest it cannot durably commit to MZR2.
    if shard_zero.leader_lease_epoch().is_none() {
        return;
    }
    let Some(initial_rec) = shard_zero.get_shard(shard_id) else {
        return;
    };
    if initial_rec.state == "split"
        || initial_rec.owner_node_id != node_id
        || initial_rec.manifest_chunk_id == 0
    {
        return;
    }
    let Ok(Some(bytes)) = store.get_chunk(initial_rec.manifest_chunk_id) else {
        return;
    };
    let Ok(manifest) = LsmManifest::decode(&bytes) else {
        return;
    };
    let mut lsm = LsmEngine::open(lsm_cfg.clone(), manifest);
    let cfs = match cf_id {
        Some(cf) => vec![cf],
        None => lsm.manifest().cf_ids(),
    };

    for cf in cfs {
        let Some(rec) = shard_zero.get_shard(shard_id) else {
            return;
        };
        if rec.state == "split" || rec.owner_node_id != node_id || rec.manifest_chunk_id == 0 {
            return;
        }
        let job = if force_rewrite_clamped {
            lsm.pick_clamped_rewrite_cf(cf)
                .or_else(|| lsm.pick_compaction_cf(cf))
        } else {
            lsm.pick_compaction_cf(cf)
                .or_else(|| lsm.pick_clamped_rewrite_cf(cf))
        };
        let Some(job) = job else {
            continue;
        };
        let mut staged =
            match stage_compaction_job(&mut lsm, cf, &job, store, bg_next_sst_chunk_id) {
                Ok(s) => s,
                Err(e) => {
                    logger.warn(
                        ts_us,
                        TAG_COMPACT,
                        0,
                        shard_id,
                        ErrorCode::IoError as i64,
                        0,
                        &format!("bg stage compaction failed: {e}"),
                    );
                    continue;
                }
            };

        let new_manifest_bytes = staged.new_manifest.encode();
        let new_manifest_cid = *bg_next_manifest_chunk_id;
        *bg_next_manifest_chunk_id = bg_next_manifest_chunk_id.saturating_add(1);
        if let Err(e) = store.put_chunk(new_manifest_cid, new_manifest_bytes) {
            discard_staged_compaction(&staged, store);
            logger.warn(
                ts_us,
                TAG_COMPACT,
                0,
                shard_id,
                ErrorCode::IoError as i64,
                0,
                &format!("bg persist compacted manifest failed: {e}"),
            );
            return;
        }

        let new_size_bytes: u64 = staged
            .new_manifest
            .iter_all_ssts()
            .map(|m| m.size_bytes)
            .fold(0u64, u64::saturating_add);

        match shard_zero.update_shard_manifest_fenced(
            shard_id,
            node_id,
            rec.host_lease_epoch,
            rec.manifest_gen,
            new_manifest_cid,
            new_size_bytes,
        ) {
            Ok(true) => {
                lsm.commit_compaction_cf(cf, staged.new_manifest.clone(), &staged.obsolete_ssts);
                staged.live_chunks = lsm.manifest().all_live_chunk_ids_128();
                defer_compaction_release(&mut staged, shard_zero);
                pending_durable_gc.push(rec.manifest_chunk_id);
                for cid in &staged.report.deferred_chunks {
                    pending_durable_gc.push(*cid);
                }
                if shard_zero.leader_lease_epoch().is_some() {
                    match shard_zero.save_snapshot_with_proof(raw_store) {
                        Ok(proof) => {
                            *shard_zero_dirty = false;
                            let committed_at_ms = now_ms();
                            for cid in pending_durable_gc.drain(..) {
                                pending_gc.enqueue_after_snapshot(cid, committed_at_ms, &proof);
                            }
                        }
                        Err(e) => {
                            *shard_zero_dirty = true;
                            logger.warn(
                                ts_us,
                                TAG_COMPACT,
                                0,
                                shard_id,
                                ErrorCode::IoError as i64,
                                0,
                                &format!("bg save_snapshot_with_proof failed: {e}"),
                            );
                        }
                    }
                } else {
                    *shard_zero_dirty = true;
                }
                let _ = temp_pins;
                let manifest_gen = shard_zero
                    .get_shard(shard_id)
                    .map(|r| r.manifest_gen)
                    .unwrap_or(rec.manifest_gen.saturating_add(1));
                let owner_lane = (shard_id as usize) % lanes.max(1);
                let _ = push_lane_ctrl(
                    owner_lane,
                    LaneControl::ReloadManifest {
                        shard_id,
                        manifest_chunk_id: new_manifest_cid,
                        manifest_gen,
                    },
                    lane_ctrl_txs,
                    pending_ctrl,
                    lane_wakers,
                );
                logger.info(
                    ts_us,
                    TAG_COMPACT,
                    0,
                    shard_id,
                    staged.report.files_compacted as i64,
                    0,
                    "bg compaction committed manifest",
                );
            }
            Ok(false) => {
                // Concurrent flush/split/failover won the race; discard only our new
                // staged SSTs and new manifest so live SSTs and shared_refs are untouched.
                discard_staged_compaction(&staged, store);
                let _ = store.delete_chunk(new_manifest_cid);
                break;
            }
            Err(e) => {
                discard_staged_compaction(&staged, store);
                let _ = store.delete_chunk(new_manifest_cid);
                logger.warn(
                    ts_us,
                    TAG_COMPACT,
                    0,
                    shard_id,
                    ErrorCode::IoError as i64,
                    0,
                    &format!("bg update_shard_manifest_fenced failed: {e}"),
                );
                break;
            }
        }
    }
}

pub(super) fn prune_sent_auto_splits(
    node_id: u64,
    shard_zero: &ShardZero,
    sent_auto_splits: &mut BTreeMap<u64, (u64, Instant)>,
) {
    sent_auto_splits.retain(|&sid, _| {
        shard_zero
            .get_shard(sid)
            .is_some_and(|r| r.state != "split" && r.owner_node_id == node_id)
    });
}

#[allow(clippy::too_many_arguments)]
fn execute_bg_auto_split(
    node_id: u64,
    lanes: usize,
    shard_id: u64,
    shard_zero: &ShardZero,
    sent_auto_splits: &mut BTreeMap<u64, (u64, Instant)>,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
    store: &dyn ClusterMetaStore,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) {
    prune_sent_auto_splits(node_id, shard_zero, sent_auto_splits);
    let Some(rec) = shard_zero.get_shard(shard_id) else {
        sent_auto_splits.remove(&shard_id);
        return;
    };
    if rec.state == "split" || rec.owner_node_id != node_id || rec.manifest_chunk_id == 0 {
        sent_auto_splits.remove(&shard_id);
        return;
    }
    let now = Instant::now();
    if let Some(&(last_gen, retry_after)) = sent_auto_splits.get(&shard_id) {
        if last_gen == rec.manifest_gen && now < retry_after {
            return;
        }
    }
    let Ok(Some(bytes)) = store.get_chunk(rec.manifest_chunk_id) else {
        return;
    };
    let Ok(manifest) = LsmManifest::decode(&bytes) else {
        return;
    };
    let Some(split_key) = pick_split_key(&manifest) else {
        return;
    };
    if !rec.low_key.is_empty() && split_key.as_slice() <= rec.low_key.as_slice() {
        return;
    }
    if !rec.high_key.is_empty() && split_key.as_slice() >= rec.high_key.as_slice() {
        return;
    }
    let owner_lane = (shard_id as usize) % lanes.max(1);
    if push_lane_ctrl(
        owner_lane,
        LaneControl::AutoSplit {
            shard_id,
            split_key,
        },
        lane_ctrl_txs,
        pending_ctrl,
        lane_wakers,
    ) {
        sent_auto_splits.insert(shard_id, (rec.manifest_gen, now + AUTO_SPLIT_RETRY_BACKOFF));
        logger.info(
            ts_us,
            TAG_SPLIT,
            0,
            shard_id,
            rec.manifest_gen as i64,
            0,
            "bg dispatched auto-split control",
        );
    }
}

/// Deliver an outbox batch to `target_shard_id`: local shards receive
/// `LaneControl::ApplyOutboxLocal` on their owning lane ring (with retry queue
/// fallback), while remote shards receive `RpcRequest::OutboxApply` via the
/// bounded non-blocking `outbox_tx` sender thread (`send_framed_request`).
#[allow(clippy::too_many_arguments)]
pub(super) fn deliver_outbox_batch(
    node_id: u64,
    lanes: usize,
    shard_zero: &ShardZero,
    source_shard_id: u64,
    target_shard_id: u64,
    entries: Vec<OutboxEntry>,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
    outbox_tx: Option<&SyncSender<(SocketAddr, RpcRequest)>>,
) -> bool {
    if entries.is_empty() {
        return false;
    }
    let Some(target_rec) = shard_zero.get_shard(target_shard_id) else {
        return false;
    };
    if target_rec.state == "split" {
        return false;
    }
    if target_rec.owner_node_id == node_id {
        let target_lane = (target_shard_id as usize) % lanes.max(1);
        push_lane_ctrl(
            target_lane,
            LaneControl::ApplyOutboxLocal {
                target_shard_id,
                source_shard_id,
                entries,
            },
            lane_ctrl_txs,
            pending_ctrl,
            lane_wakers,
        )
    } else if let Some(tx) = outbox_tx {
        let Ok(addr) = target_rec.owner_addr.parse::<SocketAddr>() else {
            return false;
        };
        tx.try_send((
            addr,
            RpcRequest::OutboxApply {
                target_shard_id,
                source_shard_id,
                entries,
            },
        ))
        .is_ok()
    } else {
        false
    }
}

/// Scan any flushed raw outbox records prefixed `ob/<target_shard_be>/<seq_be>`
/// from `source_shard_id`'s persisted `LsmManifest` (CF 0), returning entries
/// matching `target_shard_id`.
pub(super) fn scan_flushed_outbox_entries(
    source_shard_id: u64,
    target_shard_id: u64,
    lsm_cfg: &LsmConfig,
    shard_zero: &ShardZero,
    store: &dyn ClusterMetaStore,
) -> Vec<OutboxEntry> {
    let Some(rec) = shard_zero.get_shard(source_shard_id) else {
        return Vec::new();
    };
    if rec.manifest_chunk_id == 0 {
        return Vec::new();
    }
    let Ok(Some(bytes)) = store.get_chunk(rec.manifest_chunk_id) else {
        return Vec::new();
    };
    let Ok(manifest) = LsmManifest::decode(&bytes) else {
        return Vec::new();
    };
    let mut lsm = LsmEngine::open(lsm_cfg.clone(), manifest);
    let mut prefix = Vec::with_capacity(11);
    prefix.extend_from_slice(b"ob/");
    prefix.extend_from_slice(&target_shard_id.to_be_bytes());
    let mut entries = Vec::new();
    let mut chunk_cache: HashMap<u128, Vec<u8>> = HashMap::new();
    let mut cursor: Option<Vec<u8>> = None;
    for _step in 0..4096 {
        match lsm.scan_prefix(&prefix, cursor.as_deref(), 64) {
            LsmScan::Done(rows) => {
                let page_len = rows.len();
                let mut last_key: Option<Vec<u8>> = None;
                for (k, v) in rows {
                    last_key = Some(k.clone());
                    if k.len() >= 19 && v.len() >= 9 {
                        let seq = u64::from_be_bytes(k[11..19].try_into().unwrap());
                        let op_kind = if v[0] == 1 { "dec" } else { "inc" }.to_string();
                        let delta = i64::from_le_bytes(v[1..9].try_into().unwrap());
                        let target_hash = v[9..].to_vec();
                        entries.push(OutboxEntry {
                            outbox_seq: seq,
                            op_kind,
                            target_hash,
                            delta,
                        });
                    }
                }
                if page_len < 64 {
                    break;
                }
                let Some(next_cursor) = last_key else {
                    break;
                };
                if cursor.as_deref() == Some(next_cursor.as_slice()) {
                    break;
                }
                cursor = Some(next_cursor);
            }
            LsmScan::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                let bytes = match chunk_cache.entry(chunk_id) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => match store.get_chunk(chunk_id)
                    {
                        Ok(Some(b)) => e.insert(b),
                        _ => break,
                    },
                };
                let start = offset as usize;
                let end = start.saturating_add(len as usize);
                if end > bytes.len() || lsm.on_meta_loaded(sst_id, &bytes[start..end]).is_err() {
                    break;
                }
            }
            LsmScan::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                let bytes = match chunk_cache.entry(chunk_id) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => match store.get_chunk(chunk_id)
                    {
                        Ok(Some(b)) => e.insert(b),
                        _ => break,
                    },
                };
                let start = offset as usize;
                let end = start.saturating_add(len as usize);
                if end > bytes.len()
                    || lsm
                        .on_block_loaded(sst_id, offset, &bytes[start..end])
                        .is_err()
                {
                    break;
                }
            }
        }
    }
    entries
}

pub(super) fn send_framed_request(
    addr: SocketAddr,
    req: RpcRequest,
    auth_token: &[u8],
    timeout: Duration,
) -> Result<RpcResponse, String> {
    let mut stream = TcpStream::connect_timeout(&addr, timeout)
        .map_err(|e| format!("connect {addr}: {e}"))?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    let mut env = RequestEnvelope::new(req);
    env.auth_token = auth_token.to_vec();
    let payload = encode_request_envelope(&env).map_err(|e| e.to_string())?;
    let len = u32::try_from(payload.len()).map_err(|_| "request too large".to_string())?;
    stream
        .write_all(&len.to_le_bytes())
        .and_then(|()| stream.write_all(&payload))
        .and_then(|()| stream.flush())
        .map_err(|e| format!("write {addr}: {e}"))?;
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .map_err(|e| format!("read len {addr}: {e}"))?;
    let resp_len = u32::from_le_bytes(len_buf) as usize;
    if resp_len == 0 || resp_len > MAX_FRAME_BYTES {
        return Err(format!("invalid response frame length {resp_len} from {addr}"));
    }
    let mut resp_buf = vec![0u8; resp_len];
    stream
        .read_exact(&mut resp_buf)
        .map_err(|e| format!("read body {addr}: {e}"))?;
    decode_response(&resp_buf).map_err(|e| e.to_string())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn process_bg_job(
    node_id: u64,
    lanes: usize,
    pins_chunk_id: u128,
    lsm_cfg: &LsmConfig,
    shard_zero: &ShardZero,
    bg_next_sst_chunk_id: &mut u128,
    bg_next_manifest_chunk_id: &mut u128,
    sent_auto_splits: &mut BTreeMap<u64, (u64, Instant)>,
    shard_zero_dirty: &mut bool,
    lane_ctrl_txs: &mut [Producer<LaneControl>],
    pending_ctrl: &mut [VecDeque<LaneControl>],
    lane_wakers: &[Arc<LaneWaker>],
    outbox_tx: Option<&SyncSender<(SocketAddr, RpcRequest)>>,
    job: BgJob,
    pending_gc: &mut PendingManifestGc,
    pending_durable_gc: &mut Vec<u128>,
    store: &dyn ClusterMetaStore,
    raw_store: &dyn ClusterMetaStore,
    temp_pins: &mut TempPinTable,
    pins_dirty: &mut bool,
    logger: &mut morze_logging::LaneLogger,
    ts_us: u64,
) {
    match job {
        BgJob::Compact {
            shard_id,
            cf_id,
            force_rewrite_clamped,
        } => {
            execute_bg_compact(
                node_id,
                lanes,
                shard_id,
                cf_id,
                force_rewrite_clamped,
                lsm_cfg,
                shard_zero,
                bg_next_sst_chunk_id,
                bg_next_manifest_chunk_id,
                shard_zero_dirty,
                lane_ctrl_txs,
                pending_ctrl,
                lane_wakers,
                pending_gc,
                pending_durable_gc,
                store,
                raw_store,
                temp_pins,
                logger,
                ts_us,
            );
            if !*shard_zero_dirty {
                drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
            }
        }
        BgJob::AutoSplit {
            shard_id,
            size_bytes: _,
        } => {
            execute_bg_auto_split(
                node_id,
                lanes,
                shard_id,
                shard_zero,
                sent_auto_splits,
                lane_ctrl_txs,
                pending_ctrl,
                lane_wakers,
                store,
                logger,
                ts_us,
            );
            if !*shard_zero_dirty {
                drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
            }
        }
        BgJob::DrainOutbox {
            source_shard_id,
            target_shard_id,
        } => {
            let entries = scan_flushed_outbox_entries(
                source_shard_id,
                target_shard_id,
                lsm_cfg,
                shard_zero,
                store,
            );
            let delivered = if !entries.is_empty() {
                deliver_outbox_batch(
                    node_id,
                    lanes,
                    shard_zero,
                    source_shard_id,
                    target_shard_id,
                    entries,
                    lane_ctrl_txs,
                    pending_ctrl,
                    lane_wakers,
                    outbox_tx,
                )
            } else {
                false
            };
            logger.debug(
                ts_us,
                TAG_OUTBOX,
                source_shard_id,
                target_shard_id,
                delivered as i64,
                0,
                "bg outbox drain processed",
            );
            if !*shard_zero_dirty {
                drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
            }
        }
        BgJob::ShardFlushed {
            shard_id,
            manifest_chunk_id: _,
            size_bytes,
        } => {
            logger.debug(
                ts_us,
                TAG_SEAL,
                0,
                shard_id,
                size_bytes as i64,
                0,
                "bg shard flush recorded",
            );
            if *shard_zero_dirty && shard_zero.leader_lease_epoch().is_some() {
                match shard_zero.save_snapshot_with_proof(raw_store) {
                    Ok(proof) => {
                        *shard_zero_dirty = false;
                        let committed_at_ms = now_ms();
                        for cid in pending_durable_gc.drain(..) {
                            pending_gc.enqueue_after_snapshot(cid, committed_at_ms, &proof);
                        }
                    }
                    Err(e) => {
                        logger.warn(
                            ts_us,
                            TAG_SEAL,
                            0,
                            shard_id,
                            ErrorCode::IoError as i64,
                            0,
                            &format!("bg flush save_snapshot_with_proof failed: {e}"),
                        );
                    }
                }
            }
            if !*shard_zero_dirty {
                drain_gc_with_pins(pending_gc, store, temp_pins, pins_dirty, logger, ts_us);
            }
        }
        BgJob::GcManifests {
            obsolete_chunk_id,
            obsolete_at_ms: _,
        } => {
            if let Some(cid) = obsolete_chunk_id {
                pending_durable_gc.push(cid);
            }
            *shard_zero_dirty = true;
        }
        BgJob::TempPin {
            target_hash,
            ttl_ms: _,
            expires_at_ms,
            reply,
        } => {
            let res = process_temp_pin(
                pins_chunk_id,
                target_hash,
                expires_at_ms,
                raw_store,
                temp_pins,
                pins_dirty,
                logger,
                ts_us,
            );
            if let Some(tx) = reply {
                let _ = tx.try_send(res);
            }
        }
    }
}
