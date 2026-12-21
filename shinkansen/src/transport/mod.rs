//! The transport state machine: flows, streams, credits and slots.
//! This module holds the pure state machine; the engine glue lives in
//! `bearer` and the client surface in `client`.
//!
//! The model is fixed in docs/network/design.md: one flow per
//! (peer, class); packet credits per flow; message credits per stream;
//! slots carry explicit receive addresses on the RDMA side.

pub mod flow;
pub mod stream;
pub mod slots;
pub mod pool;
pub mod rtt;

pub use flow::Flow;
pub use stream::{Stream, StreamMessage};
pub use slots::{Slots, Grant, ExplicitSlot, Owner};
pub use pool::{FramePool, FrameHandle, SlotClass};
pub use rtt::RttEstimator;

/// The receive-memory bound for one flow: at most `max_unacked_frames`
/// frames AND at most `max_bytes` bytes in flight. The frame count
/// alone under-counts: one message is one frame and a frame may be as
/// large as the bearer's `max_packet`, not the nominal `frame_size`
/// (design.md, N16 and config.md). `Budget::new` keeps the old frame-count
/// meaning and sets the byte bound to frames x frame size;
/// `with_max_bytes` sets it explicitly.
#[derive(Clone, Debug)]
pub struct Budget {
    pub max_unacked_frames: usize,
    pub frame_size: usize,
    /// The byte window: the sum of the datagram lengths (headers
    /// included) of the frames in flight may not exceed it.
    pub max_bytes: usize,
}

impl Budget {
    pub fn new(max_unacked_frames: usize, frame_size: usize) -> Self {
        Self {
            max_unacked_frames,
            frame_size,
            max_bytes: max_unacked_frames.saturating_mul(frame_size),
        }
    }

    /// Set the byte window explicitly.
    pub fn with_max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    pub fn total_bytes(&self) -> usize {
        self.max_bytes
    }
}

