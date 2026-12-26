//! Row-storage adapter bridging `turso_core` VDBE cursors to `morze-lsm`.

pub mod cursor;
pub mod engine;
pub mod memcmp;
pub mod overlay;
pub mod store;
pub mod wal;

pub use cursor::{LaneLsmCursor, MorzeCursor, MorzeLsmCursor};
pub use engine::{
    set_max_vm_steps, EngineState, LaneDbHandle, LaneRowEngine, LaneState, MorzeDbLocal,
    MorzeRowEngine, MutexState, StateAccess, TableBinding,
};
pub use memcmp::{
    decode_bool, decode_i64_compact, decode_key, encode_bool, encode_i64_compact, encode_key,
    encode_key_into, encode_row_key, encode_row_key_into, xxh3_64_be, Collation, KeyCol, KeyError,
    KeySpec, OwnedKeyCol,
};
pub use overlay::{OverlayEntry, TxnOverlay};
pub use store::{
    drive_cursor_batch_backward, drive_cursor_batch_forward, drive_cursor_op, InMemoryChunkStore,
    InMemoryWalSink, SstChunkStore, WalSink,
};
pub use wal::{
    decode_batch, decode_batch_ref, encode_batch, replay_frames_into_lsm,
    replay_frames_into_lsm_with_dedupe, DedupeEntry, ReplaySummary, WalBatch, WalBatchRef,
    WalError, WalOp, WalOpRef, FLAG_DDL_BARRIER, FLAG_HAS_OUTBOX_ROWS, MAX_KEY_LEN, MAX_OP_COUNT,
    MAX_VAL_LEN, MDBC_MAGIC, MDBC_VERSION, RESP_DDL, RESP_EXEC, RESP_EXEC_BATCH, RESP_TX_COMMIT,
};
