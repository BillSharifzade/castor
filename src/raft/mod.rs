//! Raft as a pure state machine.
//!
//! [`Raft`] performs no I/O, reads no clock and draws no random numbers. The
//! driver feeds it messages, proposals, read requests and ticks (with fresh
//! entropy supplied by the caller), then calls [`Raft::take_ready`] and carries
//! out the returned [`Ready`] in the documented order.
//!
//! Implemented: leader election with pre-vote and leader stickiness, check-quorum,
//! log replication with accelerated backtracking, persistence hooks, snapshots and
//! log compaction, and linearizable reads through ReadIndex.
//!
//! Not implemented: membership changes (the voter set is fixed at start-up),
//! learners, leadership transfer.

mod core;
mod log;
mod types;

pub use self::core::{Config, Raft, Status};
pub use self::types::*;

#[cfg(test)]
mod tests;
