//! Shared lane message types, background offload envelopes, and single-threaded WAL sink.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use morze_lsm::{LsmManifest, SstMeta};
use morzedb_proto::{OutboxEntry, RpcResponse};
use morzedb_turso_lsm::{ClearedPrefixesSnapshot, WalSink, MAX_BATCH_BYTES};
use reactor::{LaneCell, LaneQueue};

use crate::backend::DbFsBackend;
use crate::paths::{shard_wal_dir, shard_wal_path};
use crate::shard_storage::ActiveWalSeg;
use crate::shard_storage_codec::ShardManifestPtr;
use crate::shard_storage_wal::WAL_RECORD_HEADER_LEN;

use super::shard::{PendingReloadManifest, ShardExecSnapshot};

/// Raw shard manifest and WAL segment bytes loaded off-lane by `dbnode-bg`.
#[derive(Debug, Clone)]
pub struct OpenedShardData {
    pub shard_id: u64,
    pub manifest_ptr: Option<ShardManifestPtr>,
    pub lsm_manifest: LsmManifest,
    pub catalog_bytes: Vec<u8>,
    /// Ordered `(seg_seq, raw_bytes)` WAL segments at or above `flushed_wal_seg`.
    pub wal_segments: Vec<(u64, Vec<u8>)>,
    /// Outbox watermarks loaded off-lane from flushed SSTs and WAL segments.
    pub outbox_watermarks: BTreeMap<u64, u64>,
    pub outbox_max_seq: u64,
    /// Committed `ShardZero` DDL history entries for this shard's table group.
    pub group_ddl_history: Vec<crate::meta_codec::DdlHistoryRecord>,
}

/// Pre-built L0 SSTables produced in pure memory on a lane thread for off-lane upload.
#[derive(Debug, Clone)]
pub struct BuiltFlushBatch {
    pub shard_id: u64,
    pub ssts: Vec<(u32, SstMeta, Vec<u8>)>,
    pub base_manifest: LsmManifest,
    pub flushed_wal_seg: u64,
    pub flushed_tx_seq: u64,
    pub catalog_bytes: Vec<u8>,
    pub prev_ptr: Option<ShardManifestPtr>,
    pub pool_id: u32,
    pub drop_gen: u64,
    pub dropped_cfs_snapshot: BTreeSet<u32>,
    pub uncommitted_ssts_snapshot: BTreeSet<u128>,
    pub cleared_prefixes: ClearedPrefixesSnapshot,
}

/// Background job pushed non-blockingly from a lane to the background worker.
#[derive(Debug, Clone)]
pub enum BgJob {
    DeferredUnlink {
        paths: Vec<String>,
    },
    TempPin {
        target_hash: Vec<u8>,
        ttl_ms: u64,
    },
}

/// Offloaded request routed from a lane reactor to `dbnode-bg`.
#[derive(Debug, Clone)]
pub enum BgOffloadReq {
    OpenShard {
        req_id: u64,
        shard_id: u64,
    },
    FlushBuiltSsts {
        req_id: u64,
        batch: Box<BuiltFlushBatch>,
        trim_wal: bool,
    },
    CompactShard {
        req_id: u64,
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
        major: bool,
        prev_ptr: ShardManifestPtr,
        base_manifest: LsmManifest,
        catalog_bytes: Vec<u8>,
    },
    SplitShard {
        req_id: u64,
        parent_shard_id: u64,
        split_key: Vec<u8>,
        flush_batch: Option<Box<BuiltFlushBatch>>,
        base_manifest: LsmManifest,
        flushed_wal_seg: u64,
        flushed_tx_seq: u64,
        catalog_bytes: Vec<u8>,
        prev_ptr: Option<ShardManifestPtr>,
    },
    PersistDdlHistory {
        req_id: u64,
        group_name: String,
        create_group: Option<(String, String, String)>,
        ddl_sql: String,
        created_at_ms: u64,
    },
    OutboxApplyAck {
        req_id: u64,
        result: Result<(u64, u64), String>,
    },
}

/// Completion sent back from `dbnode-bg` for a [`BgOffloadReq`].
#[derive(Debug, Clone)]
pub enum BgOffloadResp {
    Ok {
        req_id: u64,
    },
    ShardOpened {
        req_id: u64,
        data: Box<OpenedShardData>,
    },
    Flushed {
        req_id: u64,
        shard_id: u64,
        pointer: ShardManifestPtr,
        bytes_written: u64,
        flushed_ssts: Vec<(u32, SstMeta)>,
        tombstone_ssts: Vec<(u32, SstMeta)>,
        lsm_manifest: LsmManifest,
        catalog_bytes: Vec<u8>,
        cleared_prefixes: ClearedPrefixesSnapshot,
    },
    Compacted {
        req_id: u64,
        shard_id: u64,
        files_compacted: u64,
        bytes_rewritten: u64,
        reload: Option<PendingReloadManifest>,
    },
    ShardSplit {
        req_id: u64,
        parent_shard_id: u64,
        left_shard_id: u64,
        right_shard_id: u64,
        route_epoch: u64,
    },
    DdlPersisted {
        req_id: u64,
        ddl_seq: u64,
    },
    Err {
        req_id: u64,
        message: String,
    },
}

/// Control messages delivered from `dbnode-bg` (or tests) to a lane reactor.
#[derive(Debug, Clone)]
pub enum LaneControl {
    ReloadManifest {
        shard_id: u64,
        reload: PendingReloadManifest,
    },
    ReloadShardManifest {
        shard_id: u64,
        reload: PendingReloadManifest,
    },
    EvictShard {
        shard_id: u64,
    },
    ApplyOutbox {
        req_id: u64,
        target_shard_id: u64,
        source_shard_id: u64,
        entries: Vec<OutboxEntry>,
    },
    SetOutboxPending {
        shard_id: u64,
        count: u64,
    },
    AdvanceDdlSeq {
        group_id: u64,
        ddl_seq: u64,
    },
    Drain,
    Shutdown,
}

/// Cooperative fiber yield point emitted by a lane handler when async I/O is required.
#[derive(Debug, Clone)]
pub enum DbFiberOp {
    SstIo {
        shard_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    },
    SstIoPump,
    WalAppend {
        shard_id: u64,
        frame: Vec<u8>,
    },
    Offload(BgOffloadReq),
}

/// Outcome of driving one cooperative fiber yield point to completion.
#[derive(Debug, Clone)]
pub enum DbFiberOutcome {
    SstBytes(Vec<u8>),
    WalAppended { seg_seq: u64 },
    Offloaded(BgOffloadResp),
    Err(String),
}

/// Result of dispatching a single RPC on a lane.
#[derive(Debug, Clone)]
pub enum LaneStepOutcome {
    Immediate(RpcResponse),
    Yield(DbFiberOp),
}

/// Prepared per-lane state staged during multi-lane DDL coordination.
pub struct PreparedDdlTx {
    pub group_name: String,
    pub ddl_sql: String,
    pub lock_tx_id: u64,
    pub expires_at_ms: u64,
    pub shard_snapshots: Vec<(u64, ShardExecSnapshot)>,
    pub schema_version: u64,
}

struct DirectWalState {
    tenant_id: String,
    backend: Arc<dyn DbFsBackend>,
    max_wal_seg_bytes: u64,
    max_wal_seg_extents: u32,
    seg: ActiveWalSeg,
}

struct WalSinkFlags {
    last_seg_seq: u64,
    suppress_append: bool,
}

enum WalSinkMode {
    Buffered(LaneQueue<Vec<u8>>),
    Direct(LaneCell<DirectWalState>),
}

/// Single-lane WAL sink supporting either non-blocking buffered capture for
/// `LaneLfsBridge` or direct length-prefixed `MDBC` segment appends via
/// [`DbFsBackend`] with zero locks and zero `UnsafeCell`.
pub struct LaneWalSink {
    shard_id: u64,
    flags: LaneCell<WalSinkFlags>,
    mode: WalSinkMode,
}

impl LaneWalSink {
    /// Construct a non-blocking buffered WAL sink whose committed frames are
    /// drained via [`Self::drain_pending_frames`] and submitted to `LaneLfsBridge`.
    pub fn new_buffered(shard_id: u64, initial_seg_seq: u64) -> Self {
        Self {
            shard_id,
            flags: LaneCell::new(WalSinkFlags {
                last_seg_seq: initial_seg_seq,
                suppress_append: false,
            }),
            mode: WalSinkMode::Buffered(LaneQueue::new()),
        }
    }

    /// Construct a direct single-lane WAL sink appending length-prefixed `MDBC`
    /// frames directly to `backend` with automatic rollover and error roll-forward.
    pub fn new_direct(
        tenant_id: String,
        shard_id: u64,
        backend: Arc<dyn DbFsBackend>,
        max_wal_seg_bytes: u64,
        max_wal_seg_extents: u32,
        initial_seg_seq: u64,
    ) -> Self {
        let seg_seq = initial_seg_seq.max(1);
        Self {
            shard_id,
            flags: LaneCell::new(WalSinkFlags {
                last_seg_seq: seg_seq,
                suppress_append: false,
            }),
            mode: WalSinkMode::Direct(LaneCell::new(DirectWalState {
                tenant_id,
                backend,
                max_wal_seg_bytes: max_wal_seg_bytes.max(1),
                max_wal_seg_extents: max_wal_seg_extents.max(1),
                seg: ActiveWalSeg {
                    seg_seq,
                    extents: 0,
                    bytes: 0,
                },
            })),
        }
    }

    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }

    pub fn set_suppress_append(&self, suppress: bool) {
        self.flags.with_mut(|f| f.suppress_append = suppress);
    }

    pub fn is_buffered(&self) -> bool {
        matches!(self.mode, WalSinkMode::Buffered(_))
    }

    pub fn last_seg_seq(&self) -> u64 {
        self.flags.with(|f| f.last_seg_seq)
    }

    pub fn set_last_seg_seq(&self, seg_seq: u64) {
        self.flags.with_mut(|f| {
            if seg_seq > f.last_seg_seq {
                f.last_seg_seq = seg_seq;
            }
        });
    }

    /// Advance the active segment sequence in direct mode so subsequent appends
    /// start at least at `next_seg_seq`.
    pub fn set_wal_seg_seq(&self, next_seg_seq: u64) {
        let target = next_seg_seq.max(1);
        if let WalSinkMode::Direct(ref cell) = self.mode {
            cell.with_mut(|st| {
                if st.seg.seg_seq < target {
                    st.seg = ActiveWalSeg {
                        seg_seq: target,
                        extents: 0,
                        bytes: 0,
                    };
                }
            });
        }
    }

    /// Drain all buffered `MDBC` v2 commit frames on the owning lane thread.
    pub fn drain_pending_frames(&self, out: &mut Vec<Vec<u8>>) {
        if let WalSinkMode::Buffered(ref q) = self.mode {
            q.drain_into(out);
        }
    }
}

impl WalSink for LaneWalSink {
    fn append(&self, frame: &[u8]) -> Result<(), String> {
        if self.flags.with(|f| f.suppress_append) {
            return Ok(());
        }
        match self.mode {
            WalSinkMode::Buffered(ref q) => {
                q.push(frame.to_vec());
                Ok(())
            }
            WalSinkMode::Direct(ref cell) => {
                if frame.len() > MAX_BATCH_BYTES {
                    return Err(format!(
                        "WAL frame length {} exceeds maximum {MAX_BATCH_BYTES}",
                        frame.len()
                    ));
                }
                let len_u32 = u32::try_from(frame.len())
                    .map_err(|_| "WAL frame length exceeds u32::MAX".to_string())?;
                let mut record = Vec::with_capacity(WAL_RECORD_HEADER_LEN + frame.len());
                record.extend_from_slice(&len_u32.to_le_bytes());
                record.extend_from_slice(frame);
                let rec_len = record.len() as u64;

                let seg_seq = cell.with_mut(|st| -> Result<u64, String> {
                    let need_roll = st.seg.extents > 0
                        && (st.seg.extents >= st.max_wal_seg_extents
                            || st.seg.bytes.saturating_add(rec_len) > st.max_wal_seg_bytes);
                    if need_roll {
                        st.seg = ActiveWalSeg {
                            seg_seq: st.seg.seg_seq.saturating_add(1),
                            extents: 0,
                            bytes: 0,
                        };
                    }
                    let seg_seq = st.seg.seg_seq;
                    let wal_dir = shard_wal_dir(&st.tenant_id, self.shard_id);
                    st.backend.mkdir_p(&wal_dir).map_err(|e| e.to_string())?;
                    let path = shard_wal_path(&st.tenant_id, self.shard_id, seg_seq);
                    if let Err(err) = st.backend.append_file(&path, &record) {
                        // Roll forward so subsequent appends never mix onto a potentially torn segment.
                        if st.seg.seg_seq <= seg_seq {
                            st.seg = ActiveWalSeg {
                                seg_seq: seg_seq.saturating_add(1),
                                extents: 0,
                                bytes: 0,
                            };
                        }
                        return Err(err.to_string());
                    }
                    if st.seg.seg_seq == seg_seq {
                        st.seg.extents = st.seg.extents.saturating_add(1);
                        st.seg.bytes = st.seg.bytes.saturating_add(rec_len);
                    }
                    Ok(seg_seq)
                })?;
                self.set_last_seg_seq(seg_seq);
                Ok(())
            }
        }
    }
}
