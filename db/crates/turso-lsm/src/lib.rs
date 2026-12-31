//! Row-storage adapter bridging `turso_core` VDBE cursors to `morze-lsm`.

pub mod async_io;
pub mod cursor;
pub mod engine;
pub mod memcmp;
pub mod overlay;
pub mod record_codec;
pub mod store;
pub mod wal;

pub use async_io::{AsyncSstIo, PendingSstRead, SstReadHandle, SstReadKind};
pub use cursor::{LaneLsmCursor, MorzeCursor, MorzeLsmCursor};
pub use engine::{
    set_max_vm_steps, ClearedPrefixesSnapshot, ColumnType, EngineState, KeyLayout, LaneDbHandle,
    LaneRowEngine, LaneState, MorzeDbLocal, MorzeRowEngine, MutexState, StateAccess, TableBinding,
};
pub use memcmp::{
    decode_key, decode_single_i64, encode_key, encode_row_key, is_valid_column_lead_byte,
    xxh3_64_be, Collation, KeyCol, KeyError, KeySpec, OwnedKeyCol,
};
pub use overlay::{OverlayEntry, OverlayError, TxnOverlay, DEFAULT_MAX_TX_BYTES};
pub use record_codec::{to_pax_column_type, SqliteRecordCodec};
pub use store::{
    drive_cursor_batch_backward, drive_cursor_batch_backward_with_scratch,
    drive_cursor_batch_forward, drive_cursor_batch_forward_with_scratch, drive_cursor_op,
    drive_get_cf, materialize_cleared_prefixes_into_lsm, InMemoryChunkStore, InMemoryWalSink,
    SstChunkStore, WalSink,
};
pub use wal::{
    decode_batch, decode_batch_ref, encode_batch, encode_batch_borrowed, replay_frames_into_lsm,
    replay_frames_into_lsm_full, replay_frames_into_lsm_state, replay_frames_into_lsm_with_dedupe,
    DedupeEntry, ReplaySummary, WalBatch, WalBatchRef, WalError, WalOp, WalOpRef, FLAG_DDL_BARRIER,
    FLAG_HAS_OUTBOX_ROWS, MAX_BATCH_BYTES, MAX_KEY_LEN, MAX_OP_COUNT, MAX_VAL_LEN, MDBC_MAGIC,
    MDBC_VERSION, RESP_DDL, RESP_EXEC, RESP_EXEC_BATCH, RESP_TX_COMMIT,
};
