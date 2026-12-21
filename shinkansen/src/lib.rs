//! shinkansen: the network engine, one wire format over UDP and RDMA bearers.
//!
//! Implemented: the reactor (one thread per core: the task executor,
//! timer wheel, SPSC ring, fibers and the self-owned run loop,
//! re-exported from the `reactor` crate), the transport state machine
//! (flows, streams, credits, slots), the RPC surface (headers, frames,
//! ops), the UDP bearer and the io_uring bearers. The reactor drives
//! the session through `reactor::drive`; the examples show both that
//! shape and the plain poll loop.
//!
//! The RDMA bearer and AF_XDP are stubs here and are tracked in
//! docs/network/design.md (section N9) and docs/reactor/reactor.md.

#![deny(unused_must_use)]

pub mod config;
#[cfg(feature = "fiber")]
pub mod reactor;
pub mod transport;
pub mod rpc;
pub mod bearer;
pub mod client;

pub use config::Limits;
#[cfg(feature = "fiber")]
pub use reactor::{drive, Engine, Executor};
pub use transport::{Flow, Stream, Budget};
pub use rpc::{Frame, Header, Mutability, Op, Reply, Request, StatusCode};
pub use client::Session;
