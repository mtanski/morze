//! Pure sans-IO client core for `morzedb`.
//!
//! Zero sockets, zero threads, zero `Mutex`/`RwLock`, explicit `now_ms: u64`.
//! Shared by both the Morze reactor (`laneio` + `GenericFiber`) adapter and
//! the optional Tokio async adapter.

pub mod engine;
pub mod frame;
pub mod router;

pub use engine::{
    ClientAction, ClientEvent, DbClientCore, DbCompletion, DbCoreConfig, DbOp, DbOpId,
};
pub use frame::{encode_frame_into, FrameDecoder};
pub use router::RouteTable;
