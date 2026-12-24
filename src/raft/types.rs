//! Plain data types shared by the Raft core, the codec and the node driver.

use bytes::Bytes;

/// Identifies a voter. Zero is reserved and never a valid node.
pub type NodeId = u64;
/// A Raft term.
pub type Term = u64;
/// A 1-based position in the replicated log. Zero means "before the first entry".
pub type Index = u64;

/// One replicated log entry. An empty `data` is the no-op a new leader appends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Term of the leader that created the entry.
    pub term: Term,
    /// Position in the log.
    pub index: Index,
    /// Opaque command for the state machine.
    pub data: Bytes,
}

/// The state that must survive a crash before any message that depends on it is sent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HardState {
    /// Latest term this node has seen.
    pub term: Term,
    /// Candidate that received this node's vote in `term`.
    pub vote: Option<NodeId>,
}

/// A state machine image covering the log up to and including `index`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// Last log index the image includes.
    pub index: Index,
    /// Term of that entry.
    pub term: Term,
    /// Serialised state machine.
    pub data: Bytes,
}

/// What a node currently believes it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// Replicates from a leader.
    Follower,
    /// Asking whether an election could succeed, without changing any term.
    PreCandidate,
    /// Running a real election.
    Candidate,
    /// Owns the log for the current term.
    Leader,
}

impl Role {
    /// Lower-case name used in logs and `INFO`.
    pub fn name(self) -> &'static str {
        match self {
            Role::Follower => "follower",
            Role::PreCandidate => "pre-candidate",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        }
    }
}

/// A message between two nodes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    /// Sender.
    pub from: NodeId,
    /// Recipient.
    pub to: NodeId,
    /// Sender's term, or the proposed term for a pre-vote.
    pub term: Term,
    /// Payload.
    pub body: Body,
}

/// Message payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Body {
    /// "Would you vote for me in `term`?" Changes nothing on the receiver.
    PreVote {
        /// Candidate's last log index.
        last_index: Index,
        /// Candidate's last log term.
        last_term: Term,
    },
    /// Answer to [`Body::PreVote`].
    PreVoteResp {
        /// Whether the receiver would grant a real vote.
        granted: bool,
    },
    /// Real vote request.
    Vote {
        /// Candidate's last log index.
        last_index: Index,
        /// Candidate's last log term.
        last_term: Term,
    },
    /// Answer to [`Body::Vote`].
    VoteResp {
        /// Whether the vote was granted.
        granted: bool,
    },
    /// Log replication and heartbeat.
    Append {
        /// Index of the entry just before `entries`.
        prev_index: Index,
        /// Term of that entry.
        prev_term: Term,
        /// Leader's commit index.
        commit: Index,
        /// Entries to append.
        entries: Vec<Entry>,
        /// Leadership-confirmation counter echoed in the answer (ReadIndex).
        seq: u64,
    },
    /// Answer to [`Body::Append`] and [`Body::Snapshot`].
    AppendResp {
        /// Whether the entries matched.
        success: bool,
        /// On success, highest index known to match the leader.
        match_index: Index,
        /// On failure, the leader should retry from `hint + 1`.
        hint: Index,
        /// Echo of the request's `seq`.
        seq: u64,
    },
    /// Whole-state transfer for a follower that is behind the compacted log.
    Snapshot {
        /// The image.
        snapshot: Snapshot,
        /// Leadership-confirmation counter echoed in the answer.
        seq: u64,
    },
}

/// An instruction to change what is stored on disk. Applied in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StorageOp {
    /// Remove every entry with index `>= from`.
    Truncate {
        /// First index to remove.
        from: Index,
    },
    /// Append entries after the current last entry.
    Append(Vec<Entry>),
    /// Replace the whole log with this snapshot.
    InstallSnapshot(Snapshot),
}

/// A linearizable read whose leadership has been confirmed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadState {
    /// Caller's identifier.
    pub id: u64,
    /// The read may be served once the state machine has applied this index.
    pub index: Index,
}

/// Everything the driver must do after one or more inputs, in this order:
/// persist `hard_state` and `storage`, make it durable, then send `messages`,
/// then apply `committed`, then serve `reads`.
#[derive(Debug, Default)]
pub struct Ready {
    /// Changed term or vote.
    pub hard_state: Option<HardState>,
    /// Log changes.
    pub storage: Vec<StorageOp>,
    /// Messages to send once the above is durable.
    pub messages: Vec<Message>,
    /// Newly committed entries to apply to the state machine.
    pub committed: Vec<Entry>,
    /// Reads whose leadership is confirmed.
    pub reads: Vec<ReadState>,
    /// Reads that cannot be served here, with the leader hint.
    pub failed_reads: Vec<(u64, Option<NodeId>)>,
}

impl Ready {
    /// True when there is nothing to do.
    pub fn is_empty(&self) -> bool {
        self.hard_state.is_none()
            && self.storage.is_empty()
            && self.messages.is_empty()
            && self.committed.is_empty()
            && self.reads.is_empty()
            && self.failed_reads.is_empty()
    }
}

/// The caller asked a node that is not the leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotLeader {
    /// Who the node believes the leader is.
    pub leader: Option<NodeId>,
}

/// Invalid [`Config`](super::Config).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError(pub &'static str);

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid raft config: {}", self.0)
    }
}

impl std::error::Error for ConfigError {}
