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
    /// Acknowledge before the log is synced; the sync happens on the next flush.
    AckBeforeFsync,
    /// A leader answers reads without confirming with a quorum that it is still leader.
    StaleRead,
    /// A follower keeps conflicting entries instead of replacing them with the leader's.
    NoTruncate,
    /// An off-by-one in the quorum count: one replica fewer than a majority commits.
    ShortQuorum,
}

impl Bug {
    /// Every variant.
    pub const ALL: [Bug; 5] = [
        Bug::ForgetVote,
        Bug::AckBeforeFsync,
        Bug::StaleRead,
        Bug::NoTruncate,
        Bug::ShortQuorum,
    ];

    /// Command-line name.
    pub fn name(self) -> &'static str {
        match self {
            Bug::ForgetVote => "forget-vote",
            Bug::AckBeforeFsync => "ack-before-fsync",
            Bug::StaleRead => "stale-read",
            Bug::NoTruncate => "no-truncate",
            Bug::ShortQuorum => "short-quorum",
        }
    }

    /// Parse a command-line name.
    pub fn from_name(s: &str) -> Option<Bug> {
        Bug::ALL.into_iter().find(|b| b.name() == s)
    }
}
