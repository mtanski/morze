//! Sans-IO replicated append-only log (`morze-log`).
//!
//! Zero threads, zero locks, zero async runtime. All control-plane and
//! data-plane interactions happen through [`LogManifestStore`] and
//! [`LogChunkStore`].

pub mod codec;
pub mod lfs_adapter;
pub mod model;
pub mod reader;
pub mod snode_adapter;
pub mod traits;
pub mod writer;

pub use codec::{crc32_ieee, decode_stream, encode_into, LogRecord, HEADER_LEN, MAGIC};
pub use lfs_adapter::LfsManifestStore;
pub use model::{
    AppendOutcome, LogConfig, LogError, LogManifest, RepairHint, SegmentMeta,
    DEFAULT_MAX_RPC_BYTES, DEFAULT_MAX_SEGMENT_BYTES,
};
pub use reader::LogReader;
pub use snode_adapter::{CnodeManifestStore, SnodeLogStore};
pub use traits::{LogChunkStore, LogManifestStore};
pub use writer::{derive_chunk_id, LogWriter};
