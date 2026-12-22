//! Sans-IO replicated append-only log (`morze-log`).
//!
//! Zero threads, zero locks, zero async runtime. All control-plane and
//! data-plane interactions happen through [`LogManifestStore`] and
//! [`LogChunkStore`].

#[cfg(bazel)]
pub use log_manifest_capnp;
#[cfg(not(bazel))]
#[allow(dead_code, unused_parens, clippy::all)]
pub mod log_manifest_capnp {
    include!(concat!(env!("OUT_DIR"), "/log_manifest_capnp.rs"));
}

pub mod codec;
pub mod model;
pub mod reader;
#[cfg(feature = "clients")]
pub mod snode_adapter;
pub mod traits;
pub mod writer;

pub use codec::{
    crc32_ieee, decode_manifest, decode_stream, encode_into, encode_manifest, LogRecord,
    HEADER_LEN, MAGIC,
};
pub use model::{
    AppendOutcome, LogConfig, LogError, LogManifest, RepairHint, SegmentMeta,
    DEFAULT_MAX_RPC_BYTES, DEFAULT_MAX_SEGMENT_BYTES,
};
pub use reader::LogReader;
#[cfg(feature = "clients")]
pub use snode_adapter::{CnodeManifestStore, SnodeLogStore};
pub use traits::{LogChunkStore, LogManifestStore};
pub use writer::{derive_chunk_id, LogWriter, PreparedAppend, MAX_RECONCILE_SEGMENT_BYTES};
