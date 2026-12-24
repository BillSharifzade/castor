//! The extension point: what Castor replicates.

use std::fmt;

/// A snapshot could not be loaded.
#[derive(Debug)]
pub struct RestoreError(pub String);

impl fmt::Display for RestoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot restore snapshot: {}", self.0)
    }
}

impl std::error::Error for RestoreError {}

/// A deterministic state machine driven by the replicated log.
///
/// Every replica applies the same commands in the same order and must end in the
/// same state, so `apply` may not read a clock, draw random numbers, touch the
/// network or depend on anything outside `self` and `command`.
///
/// Commands and queries are opaque bytes to Castor. Define your own encoding.
pub trait StateMachine {
    /// Apply one committed command and return the reply for the client that sent it.
    ///
    /// Must not fail: invalid commands must produce an error *reply*, the same on every replica.
    fn apply(&mut self, command: &[u8]) -> Vec<u8>;

    /// Answer a read-only query against the current state. Must not change the state.
    fn query(&self, query: &[u8]) -> Vec<u8>;

    /// Serialise the whole state. Called after applying a prefix of the log.
    fn snapshot(&self) -> Vec<u8>;

    /// Replace the whole state with one produced by [`StateMachine::snapshot`].
    fn restore(&mut self, snapshot: &[u8]) -> Result<(), RestoreError>;
}
