use std::collections::BTreeMap;

use bytes::Bytes;

use super::log::RaftLog;
use super::types::{
    Body, ConfigError, Entry, HardState, Index, Message, NodeId, NotLeader, ReadState, Ready, Role,
    Snapshot, StorageOp, Term,
};
#[cfg(feature = "bugs")]
use crate::bugs::Bug;

/// Static settings of one node.
#[derive(Clone, Debug)]
pub struct Config {
    /// This node. Non-zero.
    pub id: NodeId,
    /// Every voter, including this node. Fixed for the life of the cluster.
    pub voters: Vec<NodeId>,
    /// Ticks without hearing from a leader before an election. The actual timeout is drawn from `[t, 2t)`.
    pub election_ticks: u64,
    /// Ticks between leader heartbeats.
    pub heartbeat_ticks: u64,
    /// Soft cap on the payload bytes in one `Append`.
    pub max_append_bytes: usize,
    /// Whether a leader steps down when it has not heard from a quorum for an election timeout.
    pub check_quorum: bool,
    /// Injected defect, for simulator tests only.
    #[cfg(feature = "bugs")]
    pub bug: Option<Bug>,
}

impl Config {
    /// Sensible defaults for a 10 ms tick: 100 to 200 ms election timeout, 30 ms heartbeat.
    pub fn new(id: NodeId, voters: Vec<NodeId>) -> Config {
        Config {
            id,
            voters,
            election_ticks: 10,
            heartbeat_ticks: 3,
            max_append_bytes: 256 * 1024,
            check_quorum: true,
            #[cfg(feature = "bugs")]
            bug: None,
        }
    }

    #[cfg(feature = "bugs")]
    pub(crate) fn has_bug(&self, b: Bug) -> bool {
        self.bug == Some(b)
    }

    #[cfg(not(feature = "bugs"))]
    #[allow(clippy::unused_self)]
    pub(crate) fn has_bug(&self, _b: crate::bugs::Bug) -> bool {
        false
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if self.id == 0 || self.voters.contains(&0) {
            return Err(ConfigError("node ids must be non-zero"));
        }
        if !self.voters.contains(&self.id) {
            return Err(ConfigError("voters must include this node"));
        }
        let mut sorted = self.voters.clone();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted.len() != self.voters.len() {
            return Err(ConfigError("duplicate voter"));
        }
        if self.heartbeat_ticks == 0 || self.election_ticks < self.heartbeat_ticks * 2 {
            return Err(ConfigError(
                "election_ticks must be at least twice heartbeat_ticks",
            ));
        }
        if self.max_append_bytes == 0 {
            return Err(ConfigError("max_append_bytes must be positive"));
        }
        Ok(())
    }
}

/// A read-only view for monitoring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    /// Current role.
    pub role: Role,
    /// Current term.
    pub term: Term,
    /// Believed leader.
    pub leader: Option<NodeId>,
    /// Candidate this node voted for in the current term.
    pub vote: Option<NodeId>,
    /// Highest committed index.
    pub commit: Index,
    /// Highest index handed out for application.
    pub applied: Index,
    /// Last log index.
    pub last_index: Index,
    /// Last compacted index.
    pub snapshot_index: Index,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flow {
    /// Next index is a guess; wait for an answer before sending more.
    Probe,
    /// Streaming: send optimistically.
    Replicate,
}

#[derive(Clone, Debug)]
struct Progress {
    next: Index,
    matched: Index,
    flow: Flow,
    probe_sent: bool,
    acked_seq: u64,
    active: bool,
    sent_commit: Index,
    snapshot_sent_at: Option<u64>,
}

impl Progress {
    fn new(next: Index) -> Progress {
        Progress {
            next,
            matched: 0,
            flow: Flow::Probe,
            probe_sent: false,
            acked_seq: 0,
            active: false,
            sent_commit: 0,
            snapshot_sent_at: None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct PendingRead {
    id: u64,
    index: Index,
    seq: u64,
}

/// The Raft state machine. See the [module documentation](self).
#[derive(Debug)]
pub struct Raft {
    cfg: Config,
    peers: Vec<NodeId>,
    hs: HardState,
    hs_dirty: bool,
    role: Role,
    leader: Option<NodeId>,
    log: RaftLog,
    snapshot: Option<Snapshot>,
    commit: Index,
    applied: Index,

    now: u64,
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    votes: BTreeMap<NodeId, bool>,

    progress: BTreeMap<NodeId, Progress>,
    noop_index: Index,
    need_broadcast: bool,
    force_broadcast: bool,

    read_seq: u64,
    pending_reads: Vec<PendingRead>,
    deferred_reads: Vec<u64>,

    ready: Ready,
}

impl Raft {
    /// Start a node from what recovery found on disk.
    ///
    /// `entries` must follow `snapshot` directly (or start at index 1 without one).
    pub fn new(
        cfg: Config,
        hs: HardState,
        snapshot: Option<Snapshot>,
        entries: Vec<Entry>,
    ) -> Result<Raft, ConfigError> {
        cfg.validate()?;
        let (snap_index, snap_term) = snapshot.as_ref().map_or((0, 0), |s| (s.index, s.term));
        let mut expect = snap_index;
        for e in &entries {
            expect += 1;
            if e.index != expect {
                return Err(ConfigError("recovered entries are not contiguous"));
            }
        }
        let peers = cfg
            .voters
            .iter()
            .copied()
            .filter(|&v| v != cfg.id)
            .collect();
        Ok(Raft {
            peers,
            cfg,
            hs,
            hs_dirty: false,
            role: Role::Follower,
            leader: None,
            log: RaftLog::new(snap_index, snap_term, entries),
            snapshot,
            commit: snap_index,
            applied: snap_index,
            now: 0,
            election_elapsed: 0,
            election_timeout: 0,
            heartbeat_elapsed: 0,
            votes: BTreeMap::new(),
            progress: BTreeMap::new(),
            noop_index: 0,
            need_broadcast: false,
            force_broadcast: false,
            read_seq: 0,
            pending_reads: Vec::new(),
            deferred_reads: Vec::new(),
            ready: Ready::default(),
        })
    }

    /// This node's id.
    pub fn id(&self) -> NodeId {
        self.cfg.id
    }

    /// Current monitoring view.
    pub fn status(&self) -> Status {
        Status {
            role: self.role,
            term: self.hs.term,
            leader: self.leader,
            vote: self.hs.vote,
            commit: self.commit,
            applied: self.applied,
            last_index: self.log.last_index(),
            snapshot_index: self.log.snap_index(),
        }
    }

    /// Current role.
    pub fn role(&self) -> Role {
        self.role
    }

    /// Current term.
    pub fn term(&self) -> Term {
        self.hs.term
    }

    /// The latest snapshot this node holds.
    pub fn snapshot(&self) -> Option<&Snapshot> {
        self.snapshot.as_ref()
    }

    /// The static configuration.
    pub fn config(&self) -> &Config {
        &self.cfg
    }

    /// The log entries after the last snapshot.
    pub fn log_entries(&self) -> Vec<Entry> {
        self.log.all()
    }

    /// Current term and vote, as they should be on disk.
    pub fn hard_state(&self) -> HardState {
        self.persisted_hard_state()
    }

    fn quorum(&self) -> usize {
        self.cfg.voters.len() / 2 + 1
    }

    // ----- inputs ---------------------------------------------------------------------------------

    /// Advance logical time by one tick. `entropy` is used only to pick a fresh election timeout.
    pub fn tick(&mut self, entropy: u64) {
        self.now += 1;
        self.election_elapsed += 1;
        if self.election_timeout == 0 {
            self.election_timeout = self.cfg.election_ticks + entropy % self.cfg.election_ticks;
        }
        if self.role == Role::Leader {
            self.heartbeat_elapsed += 1;
            if self.cfg.check_quorum && self.election_elapsed >= self.cfg.election_ticks {
                self.election_elapsed = 0;
                let active = 1 + self.progress.values().filter(|p| p.active).count();
                for p in self.progress.values_mut() {
                    p.active = false;
                }
                if active < self.quorum() {
                    self.become_follower(self.hs.term, None);
                    return;
                }
            }
            if self.heartbeat_elapsed >= self.cfg.heartbeat_ticks {
                self.heartbeat_elapsed = 0;
                self.broadcast_append(true);
            }
        } else if self.election_elapsed >= self.election_timeout {
            self.start_pre_campaign();
        }
    }

    /// Append a command to the log. Only a leader accepts it.
    ///
    /// Returns the index and term the entry was given; it is committed when an entry
    /// with the same index and term shows up in [`Ready::committed`].
    pub fn propose(&mut self, data: Bytes) -> Result<(Index, Term), NotLeader> {
        if self.role != Role::Leader {
            return Err(NotLeader {
                leader: self.leader,
            });
        }
        Ok(self.append_own(data))
    }

    /// Ask for a linearizable read point. The answer arrives as a [`ReadState`] (or a failure)
    /// in a later [`Ready`].
    pub fn read_index(&mut self, id: u64) {
        if self.role != Role::Leader {
            self.ready.failed_reads.push((id, self.leader));
            return;
        }
        if self.cfg.has_bug(crate::bugs::Bug::StaleRead) {
            self.ready.reads.push(ReadState {
                id,
                index: self.commit,
            });
            return;
        }
        if self.commit < self.noop_index {
            // A leader does not know the true commit index until it has committed an entry of its own term.
            self.deferred_reads.push(id);
            return;
        }
        self.start_read(id);
    }

    /// Handle a message from a peer. Messages not addressed to this node, or from a stranger, are ignored.
    pub fn step(&mut self, m: Message) {
        if m.to != self.cfg.id || m.from == self.cfg.id || !self.cfg.voters.contains(&m.from) {
            return;
        }
        if m.term > self.hs.term {
            match &m.body {
                Body::PreVote { .. } | Body::PreVoteResp { granted: true } => {}
                Body::Append { .. } | Body::Snapshot { .. } => {
                    self.become_follower(m.term, Some(m.from))
                }
                _ => self.become_follower(m.term, None),
            }
        } else if m.term < self.hs.term {
            let reply = match m.body {
                Body::Append { .. } | Body::Snapshot { .. } => Some(Body::AppendResp {
                    success: false,
                    match_index: 0,
                    hint: 0,
                    seq: 0,
                }),
                Body::PreVote { .. } => Some(Body::PreVoteResp { granted: false }),
                Body::Vote { .. } => Some(Body::VoteResp { granted: false }),
                _ => None,
            };
            if let Some(body) = reply {
                self.send(m.from, self.hs.term, body);
            }
            return;
        }
        let Message {
            from, term, body, ..
        } = m;
        match body {
            Body::PreVote {
                last_index,
                last_term,
            } => self.on_pre_vote(from, term, last_index, last_term),
            Body::PreVoteResp { granted } => self.on_pre_vote_resp(from, term, granted),
            Body::Vote {
                last_index,
                last_term,
            } => self.on_vote(from, last_index, last_term),
            Body::VoteResp { granted } => self.on_vote_resp(from, granted),
            Body::Append {
                prev_index,
                prev_term,
                commit,
                entries,
                seq,
            } => self.on_append(from, prev_index, prev_term, commit, entries, seq),
            Body::AppendResp {
                success,
                match_index,
                hint,
                seq,
            } => self.on_append_resp(from, success, match_index, hint, seq),
            Body::Snapshot { snapshot, seq } => self.on_snapshot(from, snapshot, seq),
        }
    }

    /// The driver finished a snapshot of the state machine at `index` (which must be applied).
    /// The log up to and including `index` is dropped from memory.
    pub fn compact(&mut self, index: Index, data: Bytes) {
        if index <= self.log.snap_index() || index > self.applied {
            return;
        }
        let Some(term) = self.log.term_at(index) else {
            return;
        };
        self.log.compact_to(index, term);
        self.snapshot = Some(Snapshot { index, term, data });
    }

    /// Collect everything the driver must now do.
    pub fn take_ready(&mut self) -> Ready {
        if self.need_broadcast {
            self.need_broadcast = false;
            let force = std::mem::take(&mut self.force_broadcast);
            self.broadcast_append(force);
        }
        let mut r = std::mem::take(&mut self.ready);
        if self.hs_dirty {
            self.hs_dirty = false;
            r.hard_state = Some(self.persisted_hard_state());
        }
        if self.applied < self.commit {
            r.committed = self.log.range(self.applied, self.commit);
            self.applied = self.commit;
        }
        r
    }

    /// Whether [`Raft::take_ready`] would return something.
    pub fn has_ready(&self) -> bool {
        self.need_broadcast || self.hs_dirty || self.applied < self.commit || !self.ready.is_empty()
    }

    fn persisted_hard_state(&self) -> HardState {
        let mut hs = self.hs;
        if self.cfg.has_bug(crate::bugs::Bug::ForgetVote) {
            hs.vote = None;
        }
        hs
    }

    // ----- role transitions -----------------------------------------------------------------------

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        self.election_timeout = 0;
    }

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>) {
        if term > self.hs.term {
            self.hs.term = term;
            self.hs.vote = None;
            self.hs_dirty = true;
        }
        if self.role == Role::Leader {
            self.abort_reads();
            self.progress.clear();
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.votes.clear();
        self.reset_election_timer();
    }

    fn abort_reads(&mut self) {
        let hint = None;
        for r in self.pending_reads.drain(..) {
            self.ready.failed_reads.push((r.id, hint));
        }
        for id in self.deferred_reads.drain(..) {
            self.ready.failed_reads.push((id, hint));
        }
    }

    fn start_pre_campaign(&mut self) {
        if self.peers.is_empty() {
            self.campaign();
            return;
        }
        self.role = Role::PreCandidate;
        self.leader = None;
        self.votes.clear();
        self.votes.insert(self.cfg.id, true);
        self.reset_election_timer();
        let (last_index, last_term) = (self.log.last_index(), self.log.last_term());
        let proposed = self.hs.term + 1;
        for p in self.peers.clone() {
            self.send(
                p,
                proposed,
                Body::PreVote {
                    last_index,
                    last_term,
                },
            );
        }
    }

    fn campaign(&mut self) {
        self.hs.term += 1;
        self.hs.vote = Some(self.cfg.id);
        self.hs_dirty = true;
        self.role = Role::Candidate;
        self.leader = None;
        self.votes.clear();
        self.votes.insert(self.cfg.id, true);
        self.reset_election_timer();
        if self.quorum() == 1 {
            self.become_leader();
            return;
        }
        let (last_index, last_term) = (self.log.last_index(), self.log.last_term());
        for p in self.peers.clone() {
            self.send(
                p,
                self.hs.term,
                Body::Vote {
                    last_index,
                    last_term,
                },
            );
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader = Some(self.cfg.id);
        self.votes.clear();
        self.election_elapsed = 0;
        self.heartbeat_elapsed = 0;
        let next = self.log.last_index() + 1;
        self.progress = self
            .peers
            .iter()
            .map(|&p| (p, Progress::new(next)))
            .collect();
        self.pending_reads.clear();
        self.deferred_reads.clear();
        let (noop, _) = self.append_own(Bytes::new());
        self.noop_index = noop;
    }

    fn append_own(&mut self, data: Bytes) -> (Index, Term) {
        let entry = Entry {
            term: self.hs.term,
            index: self.log.last_index() + 1,
            data,
        };
        let at = (entry.index, entry.term);
        self.log.append(std::slice::from_ref(&entry));
        self.ready.storage.push(StorageOp::Append(vec![entry]));
        self.need_broadcast = true;
        self.maybe_commit();
        at
    }

    // ----- elections ------------------------------------------------------------------------------

    fn log_is_up_to_date(&self, last_index: Index, last_term: Term) -> bool {
        last_term > self.log.last_term()
            || (last_term == self.log.last_term() && last_index >= self.log.last_index())
    }

    /// A node that heard from a live leader recently refuses to help elect someone else.
    fn has_leader_lease(&self) -> bool {
        self.role == Role::Leader
            || (self.leader.is_some() && self.election_elapsed < self.cfg.election_ticks)
    }

    fn on_pre_vote(&mut self, from: NodeId, proposed: Term, last_index: Index, last_term: Term) {
        let grant = proposed > self.hs.term
            && self.log_is_up_to_date(last_index, last_term)
            && !self.has_leader_lease();
        let term = if grant { proposed } else { self.hs.term };
        self.send(from, term, Body::PreVoteResp { granted: grant });
    }

    fn on_pre_vote_resp(&mut self, from: NodeId, term: Term, granted: bool) {
        if self.role != Role::PreCandidate || (granted && term != self.hs.term + 1) {
            return;
        }
        self.votes.insert(from, granted);
        match self.tally() {
            Some(true) => self.campaign(),
            Some(false) => self.become_follower(self.hs.term, None),
            None => {}
        }
    }

    fn on_vote(&mut self, from: NodeId, last_index: Index, last_term: Term) {
        let free = self.hs.vote.is_none() || self.hs.vote == Some(from);
        let grant = free && self.log_is_up_to_date(last_index, last_term);
        if grant {
            self.hs.vote = Some(from);
            self.hs_dirty = true;
            self.election_elapsed = 0;
        }
        self.send(from, self.hs.term, Body::VoteResp { granted: grant });
    }

    fn on_vote_resp(&mut self, from: NodeId, granted: bool) {
        if self.role != Role::Candidate {
            return;
        }
        self.votes.insert(from, granted);
        match self.tally() {
            Some(true) => self.become_leader(),
            Some(false) => self.become_follower(self.hs.term, None),
            None => {}
        }
    }

    /// `Some(true)` once a quorum granted, `Some(false)` once a quorum can no longer be reached.
    fn tally(&self) -> Option<bool> {
        let granted = self.votes.values().filter(|&&g| g).count();
        let rejected = self.votes.values().filter(|&&g| !g).count();
        if granted >= self.quorum() {
            Some(true)
        } else if rejected >= self.quorum() {
            Some(false)
        } else {
            None
        }
    }

    // ----- replication: follower side -------------------------------------------------------------

    fn acknowledge_leader(&mut self, from: NodeId) -> bool {
        match self.role {
            Role::Leader => false,
            Role::Candidate | Role::PreCandidate => {
                self.become_follower(self.hs.term, Some(from));
                true
            }
            Role::Follower => {
                self.leader = Some(from);
                self.election_elapsed = 0;
                self.election_timeout = 0;
                true
            }
        }
    }

    fn on_append(
        &mut self,
        from: NodeId,
        mut prev_index: Index,
        mut prev_term: Term,
        leader_commit: Index,
        mut entries: Vec<Entry>,
        seq: u64,
    ) {
        if !self.acknowledge_leader(from) {
            return;
        }
        let term = self.hs.term;
        for (i, e) in entries.iter().enumerate() {
            if prev_index.checked_add(1 + i as u64) != Some(e.index) || e.term > term || e.term == 0
            {
                return;
            }
        }
        let snap = self.log.snap_index();
        if prev_index < snap {
            // The part below our snapshot is committed and therefore identical.
            let skip = usize::try_from(snap - prev_index)
                .unwrap_or(usize::MAX)
                .min(entries.len());
            entries.drain(..skip);
            prev_index = snap;
            prev_term = self.log.snap_term();
        }
        if self.log.term_at(prev_index) != Some(prev_term) {
            let last = self.log.last_index();
            let hint = if prev_index > last {
                last
            } else {
                let conflict = self.log.term_at(prev_index);
                let mut first = prev_index;
                while first > snap + 1 && self.log.term_at(first - 1) == conflict {
                    first -= 1;
                }
                first - 1
            };
            self.send(
                from,
                term,
                Body::AppendResp {
                    success: false,
                    match_index: 0,
                    hint: hint.max(self.commit),
                    seq,
                },
            );
            return;
        }
        let last_new = prev_index + entries.len() as u64;
        let mut fresh = Vec::new();
        for e in entries {
            if fresh.is_empty() && e.index <= self.log.last_index() {
                if self.log.term_at(e.index) == Some(e.term) {
                    continue;
                }
                if e.index <= self.commit {
                    return;
                }
                if self.cfg.has_bug(crate::bugs::Bug::NoTruncate) {
                    continue;
                }
                self.log.truncate_from(e.index);
                self.ready
                    .storage
                    .push(StorageOp::Truncate { from: e.index });
            }
            fresh.push(e);
        }
        if !fresh.is_empty() {
            self.log.append(&fresh);
            self.ready.storage.push(StorageOp::Append(fresh));
        }
        let new_commit = leader_commit.min(last_new);
        if new_commit > self.commit {
            self.commit = new_commit;
        }
        self.send(
            from,
            term,
            Body::AppendResp {
                success: true,
                match_index: last_new,
                hint: 0,
                seq,
            },
        );
    }

    fn on_snapshot(&mut self, from: NodeId, snapshot: Snapshot, seq: u64) {
        if !self.acknowledge_leader(from) {
            return;
        }
        let matched = if snapshot.index <= self.commit {
            self.commit
        } else if self.log.term_at(snapshot.index) == Some(snapshot.term) {
            self.commit = snapshot.index;
            snapshot.index
        } else {
            let index = snapshot.index;
            self.log.reset_to_snapshot(index, snapshot.term);
            self.commit = index;
            self.applied = index;
            self.snapshot = Some(snapshot.clone());
            self.ready
                .storage
                .push(StorageOp::InstallSnapshot(snapshot));
            index
        };
        self.send(
            from,
            self.hs.term,
            Body::AppendResp {
                success: true,
                match_index: matched,
                hint: 0,
                seq,
            },
        );
    }

    // ----- replication: leader side ---------------------------------------------------------------

    fn on_append_resp(
        &mut self,
        from: NodeId,
        success: bool,
        match_index: Index,
        hint: Index,
        seq: u64,
    ) {
        if self.role != Role::Leader {
            return;
        }
        let last = self.log.last_index();
        let Some(pr) = self.progress.get_mut(&from) else {
            return;
        };
        pr.active = true;
        pr.acked_seq = pr.acked_seq.max(seq);
        if success {
            let m = match_index.min(last);
            pr.matched = pr.matched.max(m);
            pr.next = pr.next.max(pr.matched + 1);
            pr.flow = Flow::Replicate;
            pr.probe_sent = false;
            pr.snapshot_sent_at = None;
            let more = pr.next <= last || pr.sent_commit < self.commit;
            self.maybe_commit();
            self.advance_reads();
            if more {
                self.send_append(from, false);
            }
        } else {
            pr.flow = Flow::Probe;
            pr.probe_sent = false;
            pr.next = (hint + 1).max(pr.matched + 1).min(pr.next);
            let behind_snapshot = pr.next <= self.log.snap_index();
            if !behind_snapshot || self.snapshot_cooled_down(from) {
                self.send_append(from, false);
            }
            self.advance_reads();
        }
    }

    fn snapshot_cooled_down(&self, to: NodeId) -> bool {
        let cooldown = self.cfg.heartbeat_ticks * 5;
        self.progress.get(&to).is_none_or(|p| {
            p.snapshot_sent_at
                .is_none_or(|at| self.now.saturating_sub(at) >= cooldown)
        })
    }

    fn broadcast_append(&mut self, force: bool) {
        for p in self.peers.clone() {
            self.send_append(p, force);
        }
    }

    fn send_append(&mut self, to: NodeId, force: bool) {
        let (next, flow, probe_sent, sent_commit) = match self.progress.get(&to) {
            Some(p) => (p.next, p.flow, p.probe_sent, p.sent_commit),
            None => return,
        };
        let snap = self.log.snap_index();
        let term = self.hs.term;
        if next <= snap {
            if self.snapshot_cooled_down(to)
                && let Some(snapshot) = self.snapshot.clone()
            {
                if let Some(p) = self.progress.get_mut(&to) {
                    p.snapshot_sent_at = Some(self.now);
                    p.probe_sent = true;
                }
                let seq = self.read_seq;
                self.send(to, term, Body::Snapshot { snapshot, seq });
            } else if force {
                let (prev_index, prev_term) = (snap, self.log.snap_term());
                let (commit, seq) = (self.commit, self.read_seq);
                self.send(
                    to,
                    term,
                    Body::Append {
                        prev_index,
                        prev_term,
                        commit,
                        entries: Vec::new(),
                        seq,
                    },
                );
            }
            return;
        }
        if flow == Flow::Probe && probe_sent && !force {
            return;
        }
        let entries = self.log.slice(next, self.cfg.max_append_bytes);
        let prev_index = next - 1;
        let Some(prev_term) = self.log.term_at(prev_index) else {
            return;
        };
        let last_sent = prev_index + entries.len() as u64;
        if entries.is_empty() && !force && sent_commit >= self.commit.min(prev_index) {
            return;
        }
        if let Some(p) = self.progress.get_mut(&to) {
            if p.flow == Flow::Replicate {
                p.next = last_sent + 1;
            } else {
                p.probe_sent = true;
            }
            p.sent_commit = p.sent_commit.max(self.commit.min(last_sent));
        }
        let (commit, seq) = (self.commit, self.read_seq);
        self.send(
            to,
            term,
            Body::Append {
                prev_index,
                prev_term,
                commit,
                entries,
                seq,
            },
        );
    }

    fn maybe_commit(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let last = self.log.last_index();
        let mut matched: Vec<Index> = self.progress.values().map(|p| p.matched).collect();
        matched.push(last);
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let short = usize::from(self.cfg.has_bug(crate::bugs::Bug::ShortQuorum));
        let Some(&n) = matched.get((self.quorum() - 1).saturating_sub(short)) else {
            return;
        };
        if n <= self.commit {
            return;
        }
        let current_term = self.log.term_at(n) == Some(self.hs.term);
        if !(current_term || self.cfg.has_bug(crate::bugs::Bug::CommitOldTerm)) {
            return;
        }
        self.commit = n;
        self.need_broadcast = true;
        if self.commit >= self.noop_index {
            for id in std::mem::take(&mut self.deferred_reads) {
                self.start_read(id);
            }
        }
    }

    // ----- ReadIndex ------------------------------------------------------------------------------

    fn start_read(&mut self, id: u64) {
        if self.peers.is_empty() {
            self.ready.reads.push(ReadState {
                id,
                index: self.commit,
            });
            return;
        }
        self.read_seq += 1;
        self.pending_reads.push(PendingRead {
            id,
            index: self.commit,
            seq: self.read_seq,
        });
        self.need_broadcast = true;
        self.force_broadcast = true;
    }

    fn advance_reads(&mut self) {
        let quorum = self.quorum();
        let mut done = 0;
        for r in &self.pending_reads {
            let acks = 1 + self
                .progress
                .values()
                .filter(|p| p.acked_seq >= r.seq)
                .count();
            if acks < quorum {
                break;
            }
            self.ready.reads.push(ReadState {
                id: r.id,
                index: r.index,
            });
            done += 1;
        }
        self.pending_reads.drain(..done);
    }

    // ----- plumbing -------------------------------------------------------------------------------

    fn send(&mut self, to: NodeId, term: Term, body: Body) {
        self.ready.messages.push(Message {
            from: self.cfg.id,
            to,
            term,
            body,
        });
    }
}
