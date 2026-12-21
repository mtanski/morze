//! The client surface: ops in, completions out.
//!
//! The modes and the failure policy live in the `px-client` crate
//! (network/client.md); this module is the shared engine-side surface.

pub mod session;

pub use crate::rpc::dispatch::Mutability;
pub use session::{Direction, Session, SubmitError};

pub enum Mode {
    Thin,
    MapAware,
    Full,
}
