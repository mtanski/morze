//! Intel ISA-L-accelerated GF(2^8) Reed-Solomon, Uniform Cauchy LRC (ULRC), and
//! Tamo-Barg erasure coding, `MZEC` shard framing, and sans-IO in-place
//! re-encoding helpers.

pub mod calc;
pub mod codec;
pub mod reencode;
pub mod stripe;
pub mod tamo_barg;
pub mod ulrc;

pub use calc::{
    calculate, format_nines, CalcReport, CalcScheme, FaultKind, FaultLayer, LayerDurabilityReport,
    TopologyParams,
};
pub use codec::{xor_parity, EcCodec, EcError, EcScheme, RepairPlan, RsCodec};
pub use reencode::{
    add_parity_in_place, transcode_extent, EcStripeGroup, ReencodeMeta, ReencodeStore,
};
pub use stripe::{
    decode_stripe, encode_stripe, pack_stripe, parse_shard_header, reconstruct_missing_shards,
    reconstruct_ulrc_local_shard, reconstruct_ulrc_local_strip, stripe_range_shard_spans,
    unpack_stripe, ShardHeader, MZEC_HEADER_LEN, MZEC_MAGIC, MZEC_VERSION,
};
pub use tamo_barg::TamoBargCodec;
pub use ulrc::UniformCauchyLrcCodec;
