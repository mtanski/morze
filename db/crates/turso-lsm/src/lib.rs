//! Row-storage adapter bridging `turso_core` VDBE cursors to `morze-lsm`.

pub mod cursor;
pub mod engine;
pub mod memcmp;
pub mod overlay;
pub mod store;
pub mod wal;

pub use cursor::MorzeLsmCursor;
pub use engine::{MorzeDbLocal, MorzeRowEngine, TableBinding};
pub use memcmp::{
    decode_key, encode_key, encode_key_into, encode_row_key, encode_row_key_into, xxh3_64_be,
    Collation, KeyCol, KeyError, KeySpec, OwnedKeyCol,
};
pub use overlay::{OverlayEntry, TxnOverlay};
pub use store::{InMemoryChunkStore, InMemoryWalSink, SstChunkStore, WalSink};
pub use wal::{
    decode_batch, encode_batch, replay_frames_into_lsm, ReplaySummary, WalBatch, WalError, WalOp,
    FLAG_DDL_BARRIER, FLAG_HAS_OUTBOX_ROWS, MAX_KEY_LEN, MAX_OP_COUNT, MAX_VAL_LEN, MDBC_MAGIC,
    MDBC_VERSION,
};
