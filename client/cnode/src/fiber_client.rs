//! Morze reactor adapter for `morze-cnode-client` (`laneio::Ring` +
//! `reactor::GenericFiber`).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::{ClusterMap, CnodeCommand, MapEpoch};
use cnode::wire::{Anchor, CnodeStatus};
use laneio::Ring;
use reactor::fiber::{GenericFiber, GenericFiberApi, GenericFiberStatus};
use shinkansen::bearer::BatchIoUring;

use crate::sansio::{CnodeClientCore, CnodeCompletion, CnodeOp, CnodeOpId, CnodeOutcome};
use crate::{anchor_auth_token, parse_anchor_peers, CnodeClientError};

/// Non-blocking `io_uring`-backed `cnode` client suitable for running directly
/// on a lane's shared [`Ring`].
pub type AsyncCnodeClient = CnodeClientCore<BatchIoUring>;

/// Suspend the current fiber to query `cnode` status.
pub fn cnode_status(
    api: &mut GenericFiberApi<'_, CnodeOp, CnodeOutcome>,
) -> Result<CnodeStatus, CnodeClientError> {
    match api.yield_op(CnodeOp::Status) {
        CnodeOutcome::Status(s) => Ok(s),
        CnodeOutcome::Error(e) => Err(e),
        _ => Err(CnodeClientError::UnexpectedReply("expected Status")),
    }
}

/// Suspend the current fiber to fetch the cluster map from the `cnode` leader.
pub fn cnode_get_map(
    api: &mut GenericFiberApi<'_, CnodeOp, CnodeOutcome>,
    since_epoch: u64,
) -> Result<ClusterMap, CnodeClientError> {
    match api.yield_op(CnodeOp::GetMap { since_epoch }) {
        CnodeOutcome::Map(m) => Ok(m),
        CnodeOutcome::Error(e) => Err(e),
        _ => Err(CnodeClientError::UnexpectedReply("expected Map")),
    }
}

/// Suspend the current fiber to incrementally synchronize `current` with the
/// `cnode` leader using `Unchanged`, multi-epoch `Deltas`, or full-snapshot
/// fallback on cold start or cache gap.
///
/// Returns `Ok(true)` if `current` was updated, or `Ok(false)` if unchanged.
pub fn cnode_sync_map(
    api: &mut GenericFiberApi<'_, CnodeOp, CnodeOutcome>,
    current: &mut Option<ClusterMap>,
) -> Result<bool, CnodeClientError> {
    let Some(cached) = current.as_mut() else {
        let map = cnode_get_map(api, 0)?;
        *current = Some(map);
        return Ok(true);
    };
    match api.yield_op(CnodeOp::SyncMap {
        since_epoch: cached.map_epoch,
    }) {
        CnodeOutcome::MapOpt(None) => Ok(false),
        CnodeOutcome::MapOpt(Some(full)) => {
            *cached = full;
            Ok(true)
        }
        CnodeOutcome::MapDeltas { map_epoch, deltas } => {
            let mut patched = cached.clone();
            let mut ok = true;
            for d in &deltas {
                if patched.apply_delta(d).is_err() {
                    ok = false;
                    break;
                }
            }
            if ok && patched.map_epoch == map_epoch {
                *cached = patched;
            } else {
                *cached = cnode_get_map(api, 0)?;
            }
            Ok(true)
        }
        CnodeOutcome::Error(e) => Err(e),
        _ => Err(CnodeClientError::UnexpectedReply("expected SyncMap")),
    }
}

/// Suspend the current fiber to read a KV entry from `cnode`.
pub fn cnode_kv_get(
    api: &mut GenericFiberApi<'_, CnodeOp, CnodeOutcome>,
    key: String,
) -> Result<Option<(String, KvEntry)>, CnodeClientError> {
    match api.yield_op(CnodeOp::KvGet { key }) {
        CnodeOutcome::KvGet(v) => Ok(v),
        CnodeOutcome::Error(e) => Err(e),
        _ => Err(CnodeClientError::UnexpectedReply("expected KvGet")),
    }
}

/// Suspend the current fiber to read a lease record from `cnode`.
pub fn cnode_lease_get(
    api: &mut GenericFiberApi<'_, CnodeOp, CnodeOutcome>,
    key: String,
) -> Result<Option<LeaseRecord>, CnodeClientError> {
    match api.yield_op(CnodeOp::LeaseGet { key }) {
        CnodeOutcome::LeaseGet(v) => Ok(v),
        CnodeOutcome::Error(e) => Err(e),
        _ => Err(CnodeClientError::UnexpectedReply("expected LeaseGet")),
    }
}

/// Suspend the current fiber to propose a [`CnodeCommand`] to the `cnode` leader.
pub fn cnode_propose(
    api: &mut GenericFiberApi<'_, CnodeOp, CnodeOutcome>,
    cmd: CnodeCommand,
) -> Result<MapEpoch, CnodeClientError> {
    match api.yield_op(CnodeOp::Propose(cmd)) {
        CnodeOutcome::Proposed(epoch) => Ok(epoch),
        CnodeOutcome::Error(e) => Err(e),
        _ => Err(CnodeClientError::UnexpectedReply("expected Proposed")),
    }
}

struct ActiveFiber {
    fiber: GenericFiber<CnodeOp, CnodeOutcome, ()>,
    started: bool,
}

/// Stackful fiber reactor over [`AsyncCnodeClient`].
///
/// Finished fibers are reclaimed immediately so long-running reactors do not
/// accumulate completed fiber state.
pub struct CnodeFiberReactor {
    client: AsyncCnodeClient,
    next_fiber_id: u64,
    fibers: HashMap<u64, ActiveFiber>,
    op_to_fiber: HashMap<CnodeOpId, u64>,
    start_scratch: Vec<u64>,
    completions: Vec<CnodeCompletion>,
}

impl CnodeFiberReactor {
    /// Construct a standalone `CnodeFiberReactor` from a cluster [`Anchor`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, CnodeClientError> {
        let peers = parse_anchor_peers(anchor)?;
        let mut client = AsyncCnodeClient::new_iouring(peers)?;
        client.set_auth_token_bytes(anchor_auth_token(anchor));
        Ok(Self {
            client,
            next_fiber_id: 1,
            fibers: HashMap::new(),
            op_to_fiber: HashMap::new(),
            start_scratch: Vec::new(),
            completions: Vec::new(),
        })
    }

    /// Attach a `CnodeFiberReactor` to an existing lane [`Ring`].
    pub fn on_ring(ring: Arc<Ring>, peers: Vec<SocketAddr>) -> Result<Self, CnodeClientError> {
        Ok(Self {
            client: AsyncCnodeClient::on_ring(ring, peers)?,
            next_fiber_id: 1,
            fibers: HashMap::new(),
            op_to_fiber: HashMap::new(),
            start_scratch: Vec::new(),
            completions: Vec::new(),
        })
    }

    /// Create a standalone `CnodeFiberReactor` with its own `io_uring` ring.
    pub fn new(peers: Vec<SocketAddr>) -> Result<Self, CnodeClientError> {
        Ok(Self {
            client: AsyncCnodeClient::new_iouring(peers)?,
            next_fiber_id: 1,
            fibers: HashMap::new(),
            op_to_fiber: HashMap::new(),
            start_scratch: Vec::new(),
            completions: Vec::new(),
        })
    }

    /// Configure an optional handshake auth token on the underlying client.
    pub fn with_auth_token(mut self, tok: Option<String>) -> Self {
        self.client = self.client.with_auth_token(tok);
        self
    }

    /// Configure the per-RPC timeout on the underlying client.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.client = self.client.with_timeout_ms(timeout_ms);
        self
    }

    /// Spawn a new fiber driven by this reactor.
    pub fn spawn<F>(&mut self, body: F)
    where
        F: FnOnce(&mut GenericFiberApi<'_, CnodeOp, CnodeOutcome>) + 'static,
    {
        let id = self.next_fiber_id;
        self.next_fiber_id = self.next_fiber_id.wrapping_add(1).max(1);
        self.fibers.insert(
            id,
            ActiveFiber {
                fiber: GenericFiber::spawn(body),
                started: false,
            },
        );
    }

    /// Returns `true` if any spawned fiber has not yet finished.
    pub fn has_live_fibers(&self) -> bool {
        !self.fibers.is_empty()
    }

    /// Drive one non-blocking poll step across all fibers and the underlying
    /// `cnode` session.
    pub fn step(&mut self, now_ms: u64) {
        self.start_scratch.clear();
        for (&id, slot) in &self.fibers {
            if !slot.started {
                self.start_scratch.push(id);
            }
        }
        let mut s = 0;
        while s < self.start_scratch.len() {
            let fid = self.start_scratch[s];
            s += 1;
            let status = if let Some(slot) = self.fibers.get_mut(&fid) {
                slot.started = true;
                slot.fiber.start()
            } else {
                continue;
            };
            match status {
                GenericFiberStatus::Waiting(op) => {
                    let op_id = self.client.submit(op, now_ms);
                    self.op_to_fiber.insert(op_id, fid);
                }
                GenericFiberStatus::Done(()) => {
                    self.fibers.remove(&fid);
                }
            }
        }

        self.completions.clear();
        self.client.poll_into(now_ms, &mut self.completions);

        let mut i = 0;
        while i < self.completions.len() {
            let done = std::mem::replace(
                &mut self.completions[i],
                CnodeCompletion {
                    op_id: 0,
                    outcome: CnodeOutcome::Error(CnodeClientError::UnexpectedReply("drained")),
                },
            );
            i += 1;
            if let Some(fid) = self.op_to_fiber.remove(&done.op_id) {
                let status = if let Some(slot) = self.fibers.get_mut(&fid) {
                    slot.fiber.resume(done.outcome)
                } else {
                    continue;
                };
                match status {
                    GenericFiberStatus::Waiting(next_op) => {
                        let next_id = self.client.submit(next_op, now_ms);
                        self.op_to_fiber.insert(next_id, fid);
                    }
                    GenericFiberStatus::Done(()) => {
                        self.fibers.remove(&fid);
                    }
                }
            }
        }
    }
}
