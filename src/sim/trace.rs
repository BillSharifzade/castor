//! What happened during a simulated run, in a form the renderers can draw.

use super::net::Partition;
use crate::raft::{Role, Term};

/// One recorded happening.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TraceKind {
    /// A node changed role or term.
    Role {
        /// Zero-based node index.
        node: usize,
        /// New role.
        role: Role,
        /// Term at that moment.
        term: Term,
    },
    /// A node lost power. `torn` means unsynced bytes were lost or damaged.
    Crash {
        /// Zero-based node index.
        node: usize,
        /// Whether the disk kept a damaged or partial tail.
        torn: bool,
    },
    /// A node came back and recovered from its disk.
    Restart {
        /// Zero-based node index.
        node: usize,
    },
    /// The network was split.
    Partition(Partition),
    /// The network was repaired.
    Heal,
    /// The highest commit index in the cluster rose.
    Commit {
        /// New highest commit index.
        index: u64,
    },
    /// A client operation finished.
    Op(OpKind),
    /// A safety property failed.
    Violation(String),
}

/// How a client operation ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpKind {
    /// Answered.
    Ok,
    /// Refused by a non-leader and retried.
    Redirected,
    /// No answer; the outcome is unknown.
    Unknown,
}

/// A full run, ordered by time.
#[derive(Clone, Debug, Default)]
pub struct Trace {
    /// Seed that produced the run.
    pub seed: u64,
    /// Number of nodes.
    pub nodes: usize,
    /// Virtual microseconds at the end of the run.
    pub end_us: u64,
    /// Virtual microseconds at which fault injection stopped.
    pub faults_end_us: u64,
    /// Events in time order.
    pub events: Vec<(u64, TraceKind)>,
}

impl Trace {
    /// Record an event.
    pub fn push(&mut self, at_us: u64, kind: TraceKind) {
        self.events.push((at_us, kind));
    }
}
