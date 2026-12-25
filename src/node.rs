//! The driver around [`Raft`]: durable storage, the state machine, client bookkeeping.
//!
//! `Node` is shared verbatim by the server and the simulator. It does no networking
//! and has no clock: callers feed it events and collect an [`Output`] from
//! [`Node::flush`]. Everything in one flush is made durable with a single `fsync`
//! before any message or client reply leaves the node (group commit).

use std::collections::{BTreeMap, VecDeque};
use std::io;

use bytes::Bytes;

use crate::fs::Fs;
use crate::raft::{
    self, Entry, Index, Message, NodeId, Raft, ReadState, Role, Snapshot, Status, StorageOp, Term,
};
use crate::sm::StateMachine;
use crate::wal::Wal;

/// Identifies one client request. Chosen by the caller.
pub type Token = u64;

/// Outcome delivered for a [`Token`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// Executed; the state machine's reply bytes.
    Ok(Vec<u8>),
    /// Not executed: this node is not the leader.
    NotLeader(Option<NodeId>),
    /// Leadership changed after the command was proposed. It may or may not take effect later.
    Unknown,
    /// Not executed: too many requests are in flight.
    Busy,
    /// Not executed: the request is empty.
    Invalid,
}

/// Settings for a [`Node`].
#[derive(Clone, Debug)]
pub struct NodeConfig {
    /// Raft settings.
    pub raft: raft::Config,
    /// Take a snapshot and compact the log once this many entries have been applied since the last one.
    pub snapshot_threshold: u64,
    /// Requests allowed in flight (proposed but unanswered, or waiting for a read point).
    pub max_pending: usize,
    /// Fill [`Output::applied`]; for the simulator's safety checks.
    pub track_applied: bool,
}

impl NodeConfig {
    /// Defaults for a given Raft configuration.
    pub fn new(raft: raft::Config) -> NodeConfig {
        NodeConfig {
            raft,
            snapshot_threshold: 10_000,
            max_pending: 50_000,
            track_applied: false,
        }
    }
}

/// An entry the state machine has applied, for safety checking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Applied {
    /// Log index.
    pub index: Index,
    /// Entry term.
    pub term: Term,
    /// FNV-1a hash of the command bytes.
    pub hash: u64,
}

/// What a [`Node::flush`] produced.
#[derive(Debug, Default)]
pub struct Output {
    /// Messages to send. Everything they depend on is already durable.
    pub messages: Vec<Message>,
    /// Answers for client requests.
    pub replies: Vec<(Token, Reply)>,
    /// Whether this flush performed an fsync.
    pub synced: bool,
    /// Entries applied during this flush (only if `track_applied`).
    pub applied: Vec<Applied>,
}

/// Counters for monitoring.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stats {
    /// fsync calls on the log.
    pub syncs: u64,
    /// Commands applied to the state machine.
    pub applied_commands: u64,
    /// Snapshots taken.
    pub snapshots: u64,
    /// Bytes cut from the log tail during recovery.
    pub recovered_discarded_bytes: u64,
}

/// A replica: Raft, log, state machine.
#[derive(Debug)]
pub struct Node<S: StateMachine, F: Fs> {
    cfg: NodeConfig,
    raft: Raft,
    sm: S,
    wal: Wal<F>,
    applied: Index,
    pending: BTreeMap<Index, (Term, Token)>,
    read_batch: Vec<(Token, Vec<u8>)>,
    waiting: BTreeMap<u64, Vec<(Token, Vec<u8>)>>,
    waiting_count: usize,
    next_read_id: u64,
    deferred_flushes: u64,
    ready_reads: VecDeque<ReadState>,
    out: Output,
    stats: Stats,
}

fn invalid(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

fn fnv(data: &[u8]) -> u64 {
    data.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

impl<S: StateMachine, F: Fs> Node<S, F> {
    /// Recover from `fs` and start as a follower.
    ///
    /// Fails if the directory belongs to another node or cluster, or if damage is found in data
    /// that had been synced (see [`Wal::open`]).
    pub fn open(cfg: NodeConfig, mut sm: S, mut fs: F) -> io::Result<Node<S, F>> {
        crate::identity::check(&mut fs, cfg.raft.id, &cfg.raft.voters)?;
        let sync_recovered = !cfg.raft.has_bug(crate::bugs::Bug::SkipRecoverySync);
        let (wal, rec) = Wal::open_with(fs, sync_recovered)?;
        if let Some(s) = &rec.snapshot {
            sm.restore(&s.data).map_err(invalid)?;
        }
        let applied = rec.snapshot.as_ref().map_or(0, |s| s.index);
        let raft = Raft::new(cfg.raft.clone(), rec.hard_state, rec.snapshot, rec.entries)
            .map_err(invalid)?;
        Ok(Node {
            cfg,
            raft,
            sm,
            wal,
            applied,
            pending: BTreeMap::new(),
            read_batch: Vec::new(),
            waiting: BTreeMap::new(),
            waiting_count: 0,
            next_read_id: 1,
            deferred_flushes: 0,
            ready_reads: VecDeque::new(),
            out: Output::default(),
            stats: Stats {
                recovered_discarded_bytes: rec.discarded_bytes,
                ..Stats::default()
            },
        })
    }

    /// This node's id.
    pub fn id(&self) -> NodeId {
        self.raft.id()
    }

    /// Current Raft status.
    pub fn status(&self) -> Status {
        self.raft.status()
    }

    /// Counters.
    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// The state machine, read-only (for tests and the simulator's convergence check).
    pub fn state_machine(&self) -> &S {
        &self.sm
    }

    /// Advance logical time by one tick.
    pub fn tick(&mut self, entropy: u64) {
        self.raft.tick(entropy);
    }

    /// Deliver a message from a peer.
    pub fn recv(&mut self, m: Message) {
        self.raft.step(m);
    }

    /// Submit a command for replication. The answer arrives in a later [`Output`].
    pub fn write(&mut self, token: Token, command: Vec<u8>) {
        if command.is_empty() {
            self.out.replies.push((token, Reply::Invalid));
        } else if self.pending.len() >= self.cfg.max_pending {
            self.out.replies.push((token, Reply::Busy));
        } else {
            match self.raft.propose(Bytes::from(command)) {
                Ok((index, term)) => {
                    self.pending.insert(index, (term, token));
                }
                Err(nl) => self.out.replies.push((token, Reply::NotLeader(nl.leader))),
            }
        }
    }

    /// Submit a linearizable read. Requests that arrive before the next flush share one leadership check.
    pub fn read(&mut self, token: Token, query: Vec<u8>) {
        if self.raft.role() != Role::Leader {
            let leader = self.raft.status().leader;
            self.out.replies.push((token, Reply::NotLeader(leader)));
        } else if self.waiting_count + self.read_batch.len() >= self.cfg.max_pending {
            self.out.replies.push((token, Reply::Busy));
        } else {
            self.read_batch.push((token, query));
        }
    }

    /// Process everything submitted so far: persist, then release messages and replies.
    ///
    /// An error means the disk failed; the node must not be used afterwards.
    pub fn flush(&mut self) -> io::Result<Output> {
        // Defect: acknowledge first, fsync only on every eighth flush.
        let defer = self.cfg.raft.has_bug(crate::bugs::Bug::AckBeforeFsync) && {
            self.deferred_flushes += 1;
            !self.deferred_flushes.is_multiple_of(8)
        };
        loop {
            if !self.read_batch.is_empty() {
                let id = self.next_read_id;
                self.next_read_id += 1;
                self.waiting_count += self.read_batch.len();
                self.waiting
                    .insert(id, std::mem::take(&mut self.read_batch));
                self.raft.read_index(id);
            }
            if !self.raft.has_ready() {
                break;
            }
            let ready = self.raft.take_ready();
            self.persist(&ready.storage, ready.hard_state.is_some(), defer)?;
            self.out.messages.extend(ready.messages);
            self.apply(ready.committed);
            self.ready_reads.extend(ready.reads);
            for (id, hint) in ready.failed_reads {
                if let Some(ws) = self.waiting.remove(&id) {
                    self.waiting_count -= ws.len();
                    self.out
                        .replies
                        .extend(ws.into_iter().map(|(t, _)| (t, Reply::NotLeader(hint))));
                }
            }
        }
        self.serve_reads();
        if self.raft.role() != Role::Leader && !self.pending.is_empty() {
            let drained = std::mem::take(&mut self.pending);
            self.out
                .replies
                .extend(drained.into_values().map(|(_, t)| (t, Reply::Unknown)));
        }
        self.maybe_snapshot()?;
        Ok(std::mem::take(&mut self.out))
    }

    fn persist(&mut self, ops: &[StorageOp], hard_state: bool, defer: bool) -> io::Result<()> {
        if hard_state {
            self.wal.put_hard_state(self.raft.hard_state());
        }
        for op in ops {
            match op {
                StorageOp::Truncate { from } => self.wal.put_truncate(*from),
                StorageOp::Append(entries) => self.wal.put_entries(entries),
                StorageOp::InstallSnapshot(s) => {
                    // Restore first: a snapshot that does not decode must not reach the disk, or this
                    // node could never start again.
                    self.sm.restore(&s.data).map_err(invalid)?;
                    self.wal.compact(s, self.raft.hard_state(), &[])?;
                    self.applied = s.index;
                    let stale = self.pending.split_off(&(s.index + 1));
                    let dropped = std::mem::replace(&mut self.pending, stale);
                    self.out
                        .replies
                        .extend(dropped.into_values().map(|(_, t)| (t, Reply::Unknown)));
                }
            }
        }
        if defer {
            #[cfg(feature = "bugs")]
            self.wal.write_without_sync()?;
        } else if self.wal.sync()? {
            self.stats.syncs += 1;
            self.out.synced = true;
        }
        Ok(())
    }

    fn apply(&mut self, entries: Vec<Entry>) {
        for e in entries {
            if !e.data.is_empty() {
                let reply = self.sm.apply(&e.data);
                self.stats.applied_commands += 1;
                if let Some((term, token)) = self.pending.remove(&e.index) {
                    let r = if term == e.term {
                        Reply::Ok(reply)
                    } else {
                        Reply::Unknown
                    };
                    self.out.replies.push((token, r));
                }
            }
            if self.cfg.track_applied {
                self.out.applied.push(Applied {
                    index: e.index,
                    term: e.term,
                    hash: fnv(&e.data),
                });
            }
            self.applied = e.index;
        }
    }

    fn serve_reads(&mut self) {
        while let Some(r) = self.ready_reads.front().copied() {
            if r.index > self.applied {
                break;
            }
            self.ready_reads.pop_front();
            if let Some(ws) = self.waiting.remove(&r.id) {
                self.waiting_count -= ws.len();
                for (token, query) in ws {
                    let reply = self.sm.query(&query);
                    self.out.replies.push((token, Reply::Ok(reply)));
                }
            }
        }
    }

    fn maybe_snapshot(&mut self) -> io::Result<()> {
        let since = self
            .applied
            .saturating_sub(self.raft.status().snapshot_index);
        if since < self.cfg.snapshot_threshold {
            return Ok(());
        }
        self.raft
            .compact(self.applied, Bytes::from(self.sm.snapshot()));
        let snap: Option<Snapshot> = self.raft.snapshot().cloned();
        if let Some(snap) = snap {
            self.wal
                .compact(&snap, self.raft.hard_state(), &self.raft.log_entries())?;
            self.stats.snapshots += 1;
        }
        Ok(())
    }
}
