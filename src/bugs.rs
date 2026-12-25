//! Deliberately broken protocol variants.
//!
//! They exist so the simulator can be shown to find real bugs. They are only
//! active when the crate is built with the `bugs` feature; otherwise every check
//! compiles to `false`.

/// One way to break the implementation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Bug {
    /// The vote is not written to disk, so a restarted node can vote twice in one term.
    ForgetVote,
    /// A leader commits an entry from an older term by counting replicas (Raft paper, figure 8).
    CommitOldTerm,
    /// Acknowledge before the log is synced; the sync happens on the next flush.
    AckBeforeFsync,
    /// A leader answers reads without confirming with a quorum that it is still leader.
    StaleRead,
    /// A follower keeps conflicting entries instead of replacing them with the leader's.
    NoTruncate,
    /// An off-by-one in the quorum count: one replica fewer than a majority commits.
    ShortQuorum,
    /// Recovery trusts the bytes it read and does not sync them, so entries that were only in the
    /// page cache when the process was killed are later acknowledged without ever reaching the disk.
    SkipRecoverySync,
}

impl Bug {
    /// Every variant.
    pub const ALL: [Bug; 7] = [
        Bug::ForgetVote,
        Bug::CommitOldTerm,
        Bug::AckBeforeFsync,
        Bug::StaleRead,
        Bug::NoTruncate,
        Bug::ShortQuorum,
        Bug::SkipRecoverySync,
    ];

    /// Command-line name.
    pub fn name(self) -> &'static str {
        match self {
            Bug::ForgetVote => "forget-vote",
            Bug::CommitOldTerm => "commit-old-term",
            Bug::AckBeforeFsync => "ack-before-fsync",
            Bug::StaleRead => "stale-read",
            Bug::NoTruncate => "no-truncate",
            Bug::ShortQuorum => "short-quorum",
            Bug::SkipRecoverySync => "skip-recovery-sync",
        }
    }

    /// Parse a command-line name.
    pub fn from_name(s: &str) -> Option<Bug> {
        Bug::ALL.into_iter().find(|b| b.name() == s)
    }
}
