use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap};

use bytes::Bytes;

use super::fs::SimFs;
use super::net::{self, NetConfig, Partition};
use super::rng::Rng;
use super::trace::{OpKind, Trace, TraceKind};
use super::{Request, Workload};
use crate::bugs::Bug;
use crate::codec::{decode_message, encode_message};
use crate::lin::{self, Budget, Event, Model, Verdict};
use crate::node::{Node, NodeConfig, Output, Reply, Token};
use crate::raft::{self, Body, Message, NodeId, Role, Term};
use crate::sm::StateMachine;

/// Everything a run depends on besides the seed.
#[derive(Clone, Debug)]
pub struct SimConfig {
    /// Cluster size.
    pub nodes: usize,
    /// Concurrent clients.
    pub clients: usize,
    /// Virtual microseconds during which faults are injected.
    pub fault_us: u64,
    /// Virtual microseconds after the faults stop in which the cluster must recover and serve requests.
    pub settle_us: u64,
    /// Time between ticks.
    pub tick_us: u64,
    /// Raft election timeout in ticks.
    pub election_ticks: u64,
    /// Raft heartbeat interval in ticks.
    pub heartbeat_ticks: u64,
    /// Network behaviour between nodes.
    pub net: NetConfig,
    /// Range of the simulated fsync latency.
    pub fsync_us: (u64, u64),
    /// Entries between snapshots.
    pub snapshot_threshold: u64,
    /// Payload bytes per replication message; small values make catch-up take several messages.
    pub max_append_bytes: usize,
    /// How long a client waits for an answer.
    pub client_timeout_us: u64,
    /// Whether to inject faults at all.
    pub faults: bool,
    /// Keep a [`Trace`].
    pub record_trace: bool,
    /// Defect to inject. Needs the `bugs` feature.
    pub bug: Option<Bug>,
}

impl SimConfig {
    /// A configuration derived from the seed, so different seeds explore different shapes.
    pub fn from_seed(seed: u64) -> SimConfig {
        let mut r = Rng::new(seed ^ 0x5eed);
        let fast = r.chance(350);
        SimConfig {
            nodes: if r.chance(600) { 3 } else { 5 },
            clients: r.range(4, 8) as usize,
            fault_us: 12_000_000,
            settle_us: 8_000_000,
            tick_us: 10_000,
            election_ticks: if fast { 4 } else { 10 },
            heartbeat_ticks: if fast { 1 } else { 3 },
            net: NetConfig {
                min_latency: 300,
                max_latency: r.range(2_000, 8_000),
                drop_per_mille: r.range(0, 60),
                dup_per_mille: r.range(0, 60),
                slow_per_mille: r.range(0, 40),
            },
            fsync_us: (500, r.range(2_000, 6_000)),
            snapshot_threshold: r.range(8, 60),
            max_append_bytes: [200, 800, 256 * 1024][r.below(3) as usize],
            client_timeout_us: 600_000,
            faults: true,
            record_trace: false,
            bug: None,
        }
    }
}

/// Which property failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViolationKind {
    /// Two leaders in one term.
    ElectionSafety,
    /// Two nodes applied different commands at the same log index.
    LogDivergence,
    /// The clients' history has no legal order.
    NotLinearizable,
    /// After faults stopped, no write succeeded.
    NoProgress,
    /// After faults stopped, replicas did not converge to the same state.
    StateDivergence,
    /// A node could not start from its own disk.
    RecoveryFailed,
    /// A message or reply failed to decode.
    Protocol,
}

impl ViolationKind {
    /// Short name.
    pub fn name(self) -> &'static str {
        match self {
            ViolationKind::ElectionSafety => "election safety",
            ViolationKind::LogDivergence => "log divergence",
            ViolationKind::NotLinearizable => "not linearizable",
            ViolationKind::NoProgress => "no progress after heal",
            ViolationKind::StateDivergence => "replicas diverged",
            ViolationKind::RecoveryFailed => "recovery failed",
            ViolationKind::Protocol => "protocol error",
        }
    }
}

/// A failed check.
#[derive(Clone, Debug)]
pub struct Violation {
    /// Which property.
    pub kind: ViolationKind,
    /// Virtual microseconds at which it was detected (the end of the run for history checks).
    pub at_us: u64,
    /// Explanation.
    pub detail: String,
}

/// Counters from a run.
#[derive(Clone, Debug, Default)]
pub struct SimStats {
    /// Cluster size.
    pub nodes: usize,
    /// Operations answered.
    pub ops_ok: u64,
    /// Operations refused by a non-leader.
    pub ops_redirected: u64,
    /// Operations with an unknown outcome.
    pub ops_unknown: u64,
    /// Leaders elected.
    pub elections: u64,
    /// Highest term seen.
    pub max_term: Term,
    /// Highest commit index.
    pub max_commit: u64,
    /// Node crashes.
    pub crashes: u64,
    /// Crashes that left a torn or lost tail.
    pub torn_writes: u64,
    /// Crashes that were process kills (written bytes survive) rather than power cuts.
    pub kills: u64,
    /// Partitions started.
    pub partitions: u64,
    /// Messages sent.
    pub messages: u64,
    /// Messages lost, blocked or sent to a dead node.
    pub messages_lost: u64,
    /// Snapshots taken across all nodes.
    pub snapshots: u64,
    /// Events processed.
    pub events: u64,
    /// Virtual microseconds simulated.
    pub virtual_us: u64,
    /// Operations in the checked history.
    pub history_ops: usize,
    /// Checker search steps.
    pub check_steps: u64,
    /// The checker ran out of budget (not a failure, but not a proof either).
    pub check_unknown: bool,
}

/// The result of one run.
#[derive(Debug)]
pub struct Outcome {
    /// Seed.
    pub seed: u64,
    /// First violation found, if any.
    pub violation: Option<Violation>,
    /// Counters.
    pub stats: SimStats,
    /// The recording, if requested.
    pub trace: Trace,
}

enum Ev {
    Tick(usize),
    Deliver {
        to: usize,
        from: usize,
        bytes: Bytes,
    },
    Release {
        node: usize,
        epoch: u64,
        msgs: Vec<Message>,
        replies: Vec<(Token, Reply)>,
    },
    Arrive {
        node: usize,
        token: Token,
        req: Request,
    },
    ClientReply {
        token: Token,
        reply: Reply,
    },
    Think(usize),
    Timeout {
        client: usize,
        token: Token,
    },
    Nemesis,
    Restart(usize),
    /// Crash a node and keep it down for `down_us` (a power cut or process kill chosen as usual).
    CrashFor {
        node: usize,
        down_us: u64,
    },
    EndFaults,
    StopClients,
    Finish,
}

struct Scheduled {
    time: u64,
    seq: u64,
    ev: Ev,
}

impl PartialEq for Scheduled {
    fn eq(&self, o: &Self) -> bool {
        (self.time, self.seq) == (o.time, o.seq)
    }
}
impl Eq for Scheduled {}
impl PartialOrd for Scheduled {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Scheduled {
    fn cmp(&self, o: &Self) -> Ordering {
        (self.time, self.seq).cmp(&(o.time, o.seq))
    }
}

struct Slot<S: StateMachine> {
    node: Option<Node<S, SimFs>>,
    fs: SimFs,
    epoch: u64,
    seen: (Role, Term),
    torn_seen: u64,
    vote_seen: Option<NodeId>,
    crash_on_vote: bool,
    /// Power cut right after this node answers an append without having synced in that flush.
    crash_on_unsynced_ack: bool,
}

struct Hist<Op, Ret> {
    client: usize,
    op: Op,
    invoke: u64,
    complete: Option<(u64, Ret)>,
    dropped: bool,
    is_read: bool,
}

/// Whether a crash is a process kill (bytes already written survive) rather than a power cut. It is
/// derived from the time, the node and a counter, so the choice costs no random numbers and every
/// run stays a function of its seed.
fn kill_now(now: u64, node: usize, salt: u64) -> bool {
    let mut x = now ^ ((node as u64) << 56) ^ salt.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (x ^ (x >> 31)) % 100 < 35
}

/// A healthy run takes about 100 thousand events; a run far beyond that is a livelock.
const MAX_EVENTS: u64 = 3_000_000;

type HistOf<W> =
    Hist<<<W as Workload>::Model as Model>::Op, <<W as Workload>::Model as Model>::Ret>;

struct ClientState {
    current: Option<(Token, usize)>,
    leader: Option<usize>,
    seq: u64,
}

struct World<'a, W: Workload> {
    w: &'a W,
    cfg: SimConfig,
    rng: Rng,
    net_rng: Rng,
    now: u64,
    seq: u64,
    logical: u64,
    queue: BinaryHeap<Reverse<Scheduled>>,
    slots: Vec<Slot<W::Sm>>,
    partition: Partition,
    clients: Vec<ClientState>,
    hist: Vec<HistOf<W>>,
    leaders: BTreeMap<Term, usize>,
    applied: BTreeMap<u64, (Term, u64)>,
    gen_clients: bool,
    heal_logical: Option<u64>,
    write_ok_after_heal: bool,
    violation: Option<Violation>,
    stats: SimStats,
    trace: Trace,
}

const CLIENT_SHIFT: u32 = 40;

impl<'a, W: Workload> World<'a, W> {
    fn new(seed: u64, cfg: &SimConfig, w: &'a W) -> Result<World<'a, W>, String> {
        let mut rng = Rng::new(seed);
        let net_rng = rng.fork(1);
        let mut slots = Vec::new();
        for i in 0..cfg.nodes {
            let fs = SimFs::new(rng.fork(100 + i as u64));
            slots.push(Slot {
                node: None,
                fs,
                epoch: 0,
                seen: (Role::Follower, 0),
                torn_seen: 0,
                vote_seen: None,
                crash_on_vote: false,
                crash_on_unsynced_ack: false,
            });
        }
        let mut world = World {
            w,
            cfg: cfg.clone(),
            rng,
            net_rng,
            now: 0,
            seq: 0,
            logical: 0,
            queue: BinaryHeap::new(),
            slots,
            partition: Partition::default(),
            clients: (0..cfg.clients)
                .map(|_| ClientState {
                    current: None,
                    leader: None,
                    seq: 0,
                })
                .collect(),
            hist: Vec::new(),
            leaders: BTreeMap::new(),
            applied: BTreeMap::new(),
            gen_clients: true,
            heal_logical: None,
            write_ok_after_heal: false,
            violation: None,
            stats: SimStats {
                nodes: cfg.nodes,
                ..SimStats::default()
            },
            trace: Trace {
                seed,
                nodes: cfg.nodes,
                faults_end_us: cfg.fault_us,
                ..Trace::default()
            },
        };
        for i in 0..cfg.nodes {
            world.boot(i).map_err(|e| format!("node {i}: {e}"))?;
            let at = world.rng.range(0, cfg.tick_us);
            world.push(at, Ev::Tick(i));
        }
        for c in 0..cfg.clients {
            let at = world.rng.range(50_000, 300_000);
            world.push(at, Ev::Think(c));
        }
        if cfg.faults {
            world.push(150_000, Ev::Nemesis);
        }
        world.push(cfg.fault_us, Ev::EndFaults);
        world.push(cfg.fault_us + cfg.settle_us, Ev::StopClients);
        world.push(cfg.fault_us + cfg.settle_us + 3_000_000, Ev::Finish);
        Ok(world)
    }

    fn node_config(&self, i: usize) -> NodeConfig {
        let voters: Vec<NodeId> = (1..=self.cfg.nodes as u64).collect();
        let mut rc = raft::Config::new(i as u64 + 1, voters);
        rc.election_ticks = self.cfg.election_ticks;
        rc.heartbeat_ticks = self.cfg.heartbeat_ticks;
        rc.max_append_bytes = self.cfg.max_append_bytes;
        #[cfg(feature = "bugs")]
        {
            rc.bug = self.cfg.bug;
        }
        let mut nc = NodeConfig::new(rc);
        nc.snapshot_threshold = self.cfg.snapshot_threshold;
        nc.track_applied = true;
        nc
    }

    fn boot(&mut self, i: usize) -> Result<(), String> {
        let cfg = self.node_config(i);
        let fs = self.slots[i].fs.clone();
        let node = Node::open(cfg, self.w.new_sm(), fs).map_err(|e| e.to_string())?;
        let st = node.status();
        self.slots[i].seen = (st.role, st.term);
        self.slots[i].vote_seen = st.vote;
        self.slots[i].node = Some(node);
        Ok(())
    }

    fn push(&mut self, at: u64, ev: Ev) {
        self.seq += 1;
        self.queue.push(Reverse(Scheduled {
            time: at,
            seq: self.seq,
            ev,
        }));
    }

    fn tick_logical(&mut self) -> u64 {
        self.logical += 1;
        self.logical
    }

    fn fail(&mut self, kind: ViolationKind, detail: String) {
        if self.violation.is_none() {
            if self.cfg.record_trace {
                self.trace.push(
                    self.now,
                    TraceKind::Violation(format!("{}: {detail}", kind.name())),
                );
            }
            self.violation = Some(Violation {
                kind,
                at_us: self.now,
                detail,
            });
        }
    }

    fn record(&mut self, kind: TraceKind) {
        if self.cfg.record_trace {
            self.trace.push(self.now, kind);
        }
    }

    // ----- main loop ------------------------------------------------------------------------------

    fn run(&mut self) {
        while let Some(Reverse(s)) = self.queue.pop() {
            self.now = s.time;
            self.stats.events += 1;
            let finished = matches!(s.ev, Ev::Finish);
            self.handle(s.ev);
            if finished || self.violation.is_some() {
                break;
            }
            if self.stats.events > MAX_EVENTS {
                self.fail(
                    ViolationKind::NoProgress,
                    format!("more than {MAX_EVENTS} events: the nodes are stuck in a message loop"),
                );
                break;
            }
        }
        self.stats.virtual_us = self.now;
        self.trace.end_us = self.now;
    }

    fn handle(&mut self, ev: Ev) {
        match ev {
            Ev::Tick(i) => {
                let at = self.now + self.cfg.tick_us - self.cfg.tick_us / 10
                    + self.rng.below(self.cfg.tick_us / 5 + 1);
                self.push(at, Ev::Tick(i));
                let entropy = self.rng.next_u64();
                if let Some(n) = self.slots[i].node.as_mut() {
                    n.tick(entropy);
                    self.step(i);
                }
            }
            Ev::Deliver { to, from, bytes } => {
                if self.partition.blocks(from, to) || self.slots[to].node.is_none() {
                    self.stats.messages_lost += 1;
                    return;
                }
                match decode_message(bytes) {
                    Ok(m) => {
                        if let Some(n) = self.slots[to].node.as_mut() {
                            n.recv(m);
                            self.step(to);
                        }
                    }
                    Err(e) => self.fail(ViolationKind::Protocol, format!("peer message: {e}")),
                }
            }
            Ev::Release {
                node,
                epoch,
                msgs,
                replies,
            } => {
                if self.slots[node].epoch != epoch {
                    return;
                }
                for m in msgs {
                    self.send(node, &m);
                }
                for (token, reply) in replies {
                    let at = self.now + self.net_rng.range(100, 600);
                    self.push(at, Ev::ClientReply { token, reply });
                }
            }
            Ev::Arrive { node, token, req } => {
                if let Some(n) = self.slots[node].node.as_mut() {
                    match req {
                        Request::Write(c) => n.write(token, c),
                        Request::Read(q) => n.read(token, q),
                    }
                    self.step(node);
                }
            }
            Ev::ClientReply { token, reply } => self.client_reply(token, reply),
            Ev::Think(c) => self.client_think(c),
            Ev::Timeout { client, token } => self.client_timeout(client, token),
            Ev::Nemesis => self.nemesis(),
            Ev::Restart(i) => self.restart(i),
            Ev::CrashFor { node, down_us } => self.crash_as(node, None, Some(down_us)),
            Ev::EndFaults => self.end_faults(),
            Ev::StopClients => self.gen_clients = false,
            Ev::Finish => self.finish(),
        }
    }

    // ----- nodes ----------------------------------------------------------------------------------

    fn step(&mut self, i: usize) {
        let Some(node) = self.slots[i].node.as_mut() else {
            return;
        };
        match node.flush() {
            Ok(out) => self.after_flush(i, out),
            Err(_) => self.crash(i),
        }
    }

    fn after_flush(&mut self, i: usize, out: Output) {
        let Some(node) = self.slots[i].node.as_ref() else {
            return;
        };
        let st = node.status();
        if (st.role, st.term) != self.slots[i].seen {
            self.slots[i].seen = (st.role, st.term);
            self.stats.max_term = self.stats.max_term.max(st.term);
            self.record(TraceKind::Role {
                node: i,
                role: st.role,
                term: st.term,
            });
            if st.role == Role::Leader {
                self.stats.elections += 1;
                match self.leaders.get(&st.term) {
                    Some(&other) if other != i => self.fail(
                        ViolationKind::ElectionSafety,
                        format!(
                            "nodes {} and {} were both leader of term {}",
                            other + 1,
                            i + 1,
                            st.term
                        ),
                    ),
                    _ => {
                        self.leaders.insert(st.term, i);
                    }
                }
            }
        }
        let voted = st.vote.is_some()
            && st.vote != self.slots[i].vote_seen
            && st.vote != Some(i as u64 + 1);
        self.slots[i].vote_seen = st.vote;
        let power_cut = voted && self.slots[i].crash_on_vote;
        if st.commit > self.stats.max_commit {
            self.stats.max_commit = st.commit;
            self.record(TraceKind::Commit { index: st.commit });
        }
        for a in &out.applied {
            match self.applied.get(&a.index) {
                Some(&(term, hash)) if (term, hash) != (a.term, a.hash) => self.fail(
                    ViolationKind::LogDivergence,
                    format!(
                        "node {} applied index {} as term {} but another node applied a different entry (term {})",
                        i + 1,
                        a.index,
                        a.term,
                        term
                    ),
                ),
                Some(_) => {}
                None => {
                    self.applied.insert(a.index, (a.term, a.hash));
                }
            }
        }
        let unsynced_ack = !out.synced
            && self.slots[i].crash_on_unsynced_ack
            && out
                .messages
                .iter()
                .any(|m| matches!(m.body, Body::AppendResp { success: true, .. }));
        if unsynced_ack {
            // The node answered an append without an fsync in this flush, then loses power, and the
            // leader that heard the answer fails soon after and stays down long enough to lose its role.
            self.slots[i].crash_on_unsynced_ack = false;
            let leader = out
                .messages
                .iter()
                .find(|m| matches!(m.body, Body::AppendResp { success: true, .. }))
                .and_then(|m| usize::try_from(m.to).ok())
                .and_then(|t| t.checked_sub(1));
            for m in &out.messages {
                self.send(i, m);
            }
            self.crash_as(i, Some(false), None);
            if let Some(l) = leader.filter(|&l| l < self.cfg.nodes) {
                let after = self.rng.range(1_000, 30_000);
                let down_us = self.rng.range(600_000, 1_500_000);
                self.push(self.now + after, Ev::CrashFor { node: l, down_us });
            }
            return;
        }
        if power_cut {
            // The vote is durable and the answer gets out, then the power fails.
            self.slots[i].crash_on_vote = false;
            for m in &out.messages {
                self.send(i, m);
            }
            self.crash(i);
            return;
        }
        if out.messages.is_empty() && out.replies.is_empty() {
            return;
        }
        let delay = if out.synced {
            self.rng.range(self.cfg.fsync_us.0, self.cfg.fsync_us.1)
        } else {
            0
        };
        let epoch = self.slots[i].epoch;
        let at = self.now + delay;
        self.push(
            at,
            Ev::Release {
                node: i,
                epoch,
                msgs: out.messages,
                replies: out.replies,
            },
        );
    }

    fn send(&mut self, from: usize, m: &Message) {
        let Some(to) = usize::try_from(m.to).ok().and_then(|t| t.checked_sub(1)) else {
            return;
        };
        if to >= self.cfg.nodes {
            return;
        }
        self.stats.messages += 1;
        if self.partition.blocks(from, to) {
            self.stats.messages_lost += 1;
            return;
        }
        let times = net::schedule(&self.cfg.net, &mut self.net_rng, self.now);
        if times.is_empty() {
            self.stats.messages_lost += 1;
        }
        let bytes = encode_message(m);
        for at in times {
            self.push(
                at,
                Ev::Deliver {
                    to,
                    from,
                    bytes: bytes.clone(),
                },
            );
        }
    }

    fn crash(&mut self, i: usize) {
        self.crash_as(i, None, None);
    }

    /// Crash node `i`. `kill` forces a process kill (`Some(true)`) or a power cut (`Some(false)`);
    /// `None` lets the armed crash or the time decide. `down_us` fixes how long it stays down.
    fn crash_as(&mut self, i: usize, kill: Option<bool>, down_us: Option<u64>) {
        if self.slots[i].node.is_none() {
            return;
        }
        let slot = &mut self.slots[i];
        let snapshots = slot.node.take().map_or(0, |n| n.stats().snapshots);
        slot.epoch += 1;
        let killed = if slot.fs.is_crashed() {
            slot.fs.was_kill()
        } else {
            kill.unwrap_or_else(|| kill_now(self.now, i, self.stats.crashes))
        };
        if killed {
            slot.fs.kill();
        } else {
            slot.fs.crash();
        }
        self.stats.kills += u64::from(killed);
        let total = slot.fs.torn_writes();
        let torn = total > slot.torn_seen;
        slot.torn_seen = total;
        self.stats.snapshots += snapshots;
        self.stats.crashes += 1;
        self.record(TraceKind::Crash { node: i, torn });
        let delay = match down_us {
            Some(d) => d,
            None if self.rng.chance(350) => self.rng.range(500, 8_000),
            None => self.rng.range(30_000, 1_200_000),
        };
        self.push(self.now + delay, Ev::Restart(i));
    }

    fn restart(&mut self, i: usize) {
        if self.slots[i].node.is_some() {
            return;
        }
        match self.boot(i) {
            Ok(()) => self.record(TraceKind::Restart { node: i }),
            Err(e) => self.fail(
                ViolationKind::RecoveryFailed,
                format!("node {}: {e}", i + 1),
            ),
        }
    }

    // ----- faults ---------------------------------------------------------------------------------

    fn current_leader(&self) -> Option<usize> {
        self.slots.iter().position(|s| {
            s.node
                .as_ref()
                .is_some_and(|n| n.status().role == Role::Leader)
        })
    }

    fn nemesis(&mut self) {
        if self.now >= self.cfg.fault_us {
            return;
        }
        let next = self.now + self.rng.range(100_000, 1_200_000);
        self.push(next, Ev::Nemesis);
        let n = self.cfg.nodes;
        match self.rng.below(100) {
            0..=24 if self.partition.is_healed() => {
                let mut p = Partition::default();
                match self.rng.below(4) {
                    0 => {
                        let victim = self
                            .current_leader()
                            .unwrap_or_else(|| self.rng.below(n as u64) as usize);
                        p.groups = (0..n).map(|i| u8::from(i == victim)).collect();
                    }
                    1 => {
                        let victim = self.rng.below(n as u64) as usize;
                        p.groups = (0..n).map(|i| u8::from(i == victim)).collect();
                    }
                    2 => {
                        p.groups = (0..n).map(|_| self.rng.below(2) as u8).collect();
                    }
                    _ => {
                        let a = self.rng.below(n as u64) as usize;
                        let b = (a + 1 + self.rng.below(n as u64 - 1) as usize) % n;
                        p.cut.push((a, b));
                        if self.rng.chance(500) {
                            p.cut.push((b, a));
                        }
                    }
                }
                self.stats.partitions += 1;
                self.record(TraceKind::Partition(p.clone()));
                self.partition = p;
            }
            25..=44 if !self.partition.is_healed() => {
                self.partition = Partition::default();
                self.record(TraceKind::Heal);
            }
            45..=54 => {
                let i = self.rng.below(n as u64) as usize;
                self.crash(i);
            }
            60..=69 => {
                if let Some(i) = self.current_leader() {
                    self.crash(i);
                }
            }
            70..=84 => {
                let i = self.rng.below(n as u64) as usize;
                if self.slots[i].node.is_some() {
                    let calls = self.rng.below(4) as u32;
                    let kill = kill_now(self.now, i, calls.into());
                    self.slots[i].fs.arm(calls, kill);
                }
            }
            85..=92 => {
                let i = self.rng.below(n as u64) as usize;
                self.slots[i].crash_on_vote = true;
            }
            55..=59 | 98..=99 => {
                // Kill a node between the write and the fsync of its next flush. After it restarts, its
                // first unsynced acknowledgement is followed by a power cut and the loss of the leader.
                let i = self.rng.below(n as u64) as usize;
                if self.slots[i].node.is_some() {
                    self.slots[i].fs.arm(1, true);
                    self.slots[i].crash_on_unsynced_ack = true;
                }
            }
            93..=94 => {
                for i in 0..n {
                    self.crash(i);
                }
            }
            95..=97 => {
                for _ in 0..n / 2 + 1 {
                    let victim = self.rng.below(n as u64) as usize;
                    self.crash(victim);
                }
            }
            _ => {}
        }
    }

    fn end_faults(&mut self) {
        if !self.partition.is_healed() {
            self.partition = Partition::default();
            self.record(TraceKind::Heal);
        }
        self.heal_logical = Some(self.logical);
    }

    // ----- clients --------------------------------------------------------------------------------

    fn client_think(&mut self, c: usize) {
        if !self.gen_clients || self.clients[c].current.is_some() {
            return;
        }
        let op = self.w.generate(&mut self.rng);
        let req = self.w.request(&op);
        let is_read = matches!(req, Request::Read(_));
        let invoke = self.tick_logical();
        let idx = self.hist.len();
        self.hist.push(Hist {
            client: c,
            op,
            invoke,
            complete: None,
            dropped: false,
            is_read,
        });
        self.clients[c].seq += 1;
        let token = ((c as u64) << CLIENT_SHIFT) | self.clients[c].seq;
        self.clients[c].current = Some((token, idx));
        let target = match self.clients[c].leader {
            Some(l) if self.rng.chance(850) => l,
            _ => self.rng.below(self.cfg.nodes as u64) as usize,
        };
        let at = self.now + self.rng.range(100, 600);
        self.push(
            at,
            Ev::Arrive {
                node: target,
                token,
                req,
            },
        );
        let at = self.now + self.cfg.client_timeout_us;
        self.push(at, Ev::Timeout { client: c, token });
    }

    fn client_reply(&mut self, token: Token, reply: Reply) {
        let c = (token >> CLIENT_SHIFT) as usize;
        let Some(&(cur, idx)) = self.clients.get(c).and_then(|s| s.current.as_ref()) else {
            return;
        };
        if cur != token {
            return;
        }
        self.clients[c].current = None;
        let mut think = self.rng.range(1_000, 15_000);
        match reply {
            Reply::Ok(bytes) => {
                let Some((op, invoke, is_read)) = self
                    .hist
                    .get(idx)
                    .map(|h| (h.op.clone(), h.invoke, h.is_read))
                else {
                    return;
                };
                match self.w.response(&op, &bytes) {
                    Ok(ret) => {
                        let at = self.tick_logical();
                        let write_after_heal =
                            self.heal_logical.is_some_and(|hl| invoke > hl) && !is_read;
                        self.write_ok_after_heal |= write_after_heal;
                        if let Some(h) = self.hist.get_mut(idx) {
                            h.complete = Some((at, ret));
                        }
                        self.stats.ops_ok += 1;
                        self.record(TraceKind::Op(OpKind::Ok));
                    }
                    Err(e) => {
                        self.fail(ViolationKind::Protocol, format!("reply to client {c}: {e}"))
                    }
                }
            }
            Reply::NotLeader(hint) => {
                if let Some(h) = self.hist.get_mut(idx) {
                    h.dropped = true;
                }
                self.clients[c].leader = hint
                    .and_then(|id| usize::try_from(id).ok())
                    .and_then(|id| id.checked_sub(1));
                self.stats.ops_redirected += 1;
                self.record(TraceKind::Op(OpKind::Redirected));
                think = self.rng.range(3_000, 30_000);
            }
            Reply::Busy | Reply::Invalid => {
                if let Some(h) = self.hist.get_mut(idx) {
                    h.dropped = true;
                }
            }
            Reply::Unknown => {
                self.stats.ops_unknown += 1;
                self.record(TraceKind::Op(OpKind::Unknown));
            }
        }
        let at = self.now + think;
        self.push(at, Ev::Think(c));
    }

    fn client_timeout(&mut self, client: usize, token: Token) {
        let Some(st) = self.clients.get_mut(client) else {
            return;
        };
        if st.current.map(|c| c.0) != Some(token) {
            return;
        }
        st.current = None;
        st.leader = None;
        self.stats.ops_unknown += 1;
        self.record(TraceKind::Op(OpKind::Unknown));
        let at = self.now + self.rng.range(1_000, 15_000);
        self.push(at, Ev::Think(client));
    }

    // ----- verdict --------------------------------------------------------------------------------

    fn finish(&mut self) {
        let mut applied = Vec::new();
        for (i, s) in self.slots.iter().enumerate() {
            match s.node.as_ref() {
                Some(n) => applied.push((i, n.status().applied, n.state_machine().snapshot())),
                None => {
                    self.fail(
                        ViolationKind::StateDivergence,
                        format!("node {} is still down", i + 1),
                    );
                    return;
                }
            }
        }
        if let Some((first, rest)) = applied.split_first() {
            for other in rest {
                if other.1 != first.1 || other.2 != first.2 {
                    self.fail(
                        ViolationKind::StateDivergence,
                        format!(
                            "node {} applied {} entries and node {} applied {}; states {}",
                            first.0 + 1,
                            first.1,
                            other.0 + 1,
                            other.1,
                            if other.2 == first.2 {
                                "equal"
                            } else {
                                "differ"
                            }
                        ),
                    );
                    return;
                }
            }
        }
        if self.cfg.faults && !self.write_ok_after_heal {
            self.fail(
                ViolationKind::NoProgress,
                format!(
                    "no write succeeded in the {} s after the faults stopped",
                    self.cfg.settle_us / 1_000_000
                ),
            );
            return;
        }
        let history: Vec<Event<_, _>> = self
            .hist
            .iter()
            .filter(|h| !h.dropped && !(h.is_read && h.complete.is_none()))
            .map(|h| Event {
                client: h.client,
                op: h.op.clone(),
                invoke: h.invoke,
                complete: h.complete.clone(),
            })
            .collect();
        let report = lin::check::<W::Model>(&history, Budget::default());
        self.stats.history_ops = report.ops;
        self.stats.check_steps = report.steps;
        match report.verdict {
            Verdict::Linearizable => {}
            Verdict::Unknown => self.stats.check_unknown = true,
            Verdict::NotLinearizable {
                partition,
                stuck,
                placed,
            } => {
                let mut detail =
                    format!("key {partition}: placed {placed} of its operations, then stuck on:");
                for s in stuck {
                    detail.push_str("\n    ");
                    detail.push_str(&s);
                }
                self.fail(ViolationKind::NotLinearizable, detail);
            }
        }
    }
}

/// Run one simulation to completion.
pub fn run<W: Workload>(seed: u64, cfg: &SimConfig, workload: &W) -> Outcome {
    match World::new(seed, cfg, workload) {
        Ok(mut world) => {
            world.run();
            let live: u64 = world
                .slots
                .iter()
                .filter_map(|s| s.node.as_ref())
                .map(|n| n.stats().snapshots)
                .sum();
            world.stats.snapshots += live;
            world.stats.torn_writes = world.slots.iter().map(|s| s.fs.torn_writes()).sum();
            Outcome {
                seed,
                violation: world.violation,
                stats: world.stats,
                trace: world.trace,
            }
        }
        Err(e) => Outcome {
            seed,
            violation: Some(Violation {
                kind: ViolationKind::RecoveryFailed,
                at_us: 0,
                detail: e,
            }),
            stats: SimStats::default(),
            trace: Trace::default(),
        },
    }
}
