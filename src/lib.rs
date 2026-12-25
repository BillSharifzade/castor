//! Castor: a replicated key-value store that speaks RESP, a Raft implementation with no
//! I/O inside, and a deterministic simulator that tries to break both.
#![forbid(unsafe_code)]

pub mod bugs;
pub mod codec;
pub mod commands;
pub mod fs;
mod identity;
pub mod kv;
pub mod lin;
pub mod node;
pub mod peer;
pub mod raft;
pub mod resp;
pub mod server;
pub mod sim;
pub mod sm;
pub mod wal;

pub use sm::StateMachine;
