//! A deterministic simulator for the whole replicated system.
//!
//! One seed fixes everything: network delay, loss, duplication and reordering,
//! partitions, crashes (including crashes in the middle of a write), lost and torn
//! unsynced bytes, and what the clients do. The real [`Node`](crate::node::Node)
//! code runs inside it, on a simulated disk and a simulated network, under virtual
//! time. Every run is judged three ways: live safety invariants, a convergence
//! check at the end, and a [linearizability check](crate::lin) of the clients'
//! history.

pub mod kv;
pub mod net;
pub mod render;
pub mod rng;
pub mod trace;

mod fs;
mod world;

pub use self::fs::SimFs;
pub use self::world::{Outcome, SimConfig, SimStats, Violation, ViolationKind, run};

use crate::lin::Model;
use crate::sm::StateMachine;

/// A request a client sends to a node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Replicated through the log.
    Write(Vec<u8>),
    /// Served by the leader after a ReadIndex round.
    Read(Vec<u8>),
}

/// What the simulator needs to know about the thing being replicated.
pub trait Workload {
    /// The replicated state machine.
    type Sm: StateMachine;
    /// The sequential specification the history is checked against.
    type Model: Model;

    /// A fresh, empty state machine.
    fn new_sm(&self) -> Self::Sm;
    /// Choose the next operation for a client.
    fn generate(&self, rng: &mut rng::Rng) -> <Self::Model as Model>::Op;
    /// Encode an operation as a request.
    fn request(&self, op: &<Self::Model as Model>::Op) -> Request;
    /// Decode the state machine's reply into the model's result type.
    fn response(
        &self,
        op: &<Self::Model as Model>::Op,
        reply: &[u8],
    ) -> Result<<Self::Model as Model>::Ret, String>;
}
