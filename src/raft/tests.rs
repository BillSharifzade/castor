//! Scenario tests for the state machine, driven by hand without the simulator.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use bytes::Bytes;

use super::*;

struct Net {
    nodes: BTreeMap<NodeId, Raft>,
    queue: VecDeque<Message>,
    isolated: BTreeSet<NodeId>,
    applied: BTreeMap<NodeId, Vec<Entry>>,
    reads: Vec<(NodeId, ReadState)>,
    failed_reads: Vec<(NodeId, u64)>,
    entropy: u64,
}

impl Net {
    fn new(n: u64) -> Net {
        let voters: Vec<NodeId> = (1..=n).collect();
        let nodes = voters
            .iter()
            .map(|&id| {
                (
                    id,
                    Raft::new(
                        Config::new(id, voters.clone()),
                        HardState::default(),
                        None,
                        Vec::new(),
                    )
                    .unwrap(),
                )
            })
            .collect();
        Net {
            nodes,
            queue: VecDeque::new(),
            isolated: BTreeSet::new(),
            applied: BTreeMap::new(),
            reads: Vec::new(),
            failed_reads: Vec::new(),
            entropy: 12345,
        }
    }

    fn from_nodes(nodes: BTreeMap<NodeId, Raft>) -> Net {
        Net {
            nodes,
            queue: VecDeque::new(),
            isolated: BTreeSet::new(),
            applied: BTreeMap::new(),
            reads: Vec::new(),
            failed_reads: Vec::new(),
            entropy: 777,
        }
    }

    fn drain(&mut self) {
        self.drain_until(|_| false);
    }

    /// Deliver messages until one satisfies `stop`; that one is delivered and then delivery halts,
    /// leaving whatever it caused unsent.
    fn drain_until(&mut self, stop: impl Fn(&Message) -> bool) {
        for _ in 0..10_000 {
            let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
            for id in ids {
                let ready = self.nodes.get_mut(&id).unwrap().take_ready();
                self.queue.extend(ready.messages);
                self.applied.entry(id).or_default().extend(ready.committed);
                self.reads.extend(ready.reads.into_iter().map(|r| (id, r)));
                self.failed_reads
                    .extend(ready.failed_reads.into_iter().map(|(r, _)| (id, r)));
            }
            if self.queue.is_empty() {
                return;
            }
            while let Some(m) = self.queue.pop_front() {
                if self.isolated.contains(&m.from) || self.isolated.contains(&m.to) {
                    continue;
                }
                let halt = stop(&m);
                if let Some(n) = self.nodes.get_mut(&m.to) {
                    n.step(m);
                }
                if halt {
                    return;
                }
            }
        }
        panic!("messages never settled");
    }

    fn tick(&mut self, times: usize) {
        for _ in 0..times {
            for n in self.nodes.values_mut() {
                self.entropy = self
                    .entropy
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                n.tick(self.entropy >> 33);
            }
            self.drain();
        }
    }

    fn leaders(&self) -> Vec<NodeId> {
        self.nodes
            .values()
            .filter(|n| n.role() == Role::Leader)
            .map(Raft::id)
            .collect()
    }

    fn elect(&mut self) -> NodeId {
        for _ in 0..200 {
            self.tick(1);
            let live: Vec<_> = self
                .leaders()
                .into_iter()
                .filter(|l| !self.isolated.contains(l))
                .collect();
            if let [l] = live[..] {
                return l;
            }
        }
        panic!("no leader elected");
    }

    fn propose(&mut self, leader: NodeId, data: &str) -> (Index, Term) {
        let r = self
            .nodes
            .get_mut(&leader)
            .unwrap()
            .propose(Bytes::copy_from_slice(data.as_bytes()))
            .unwrap();
        self.drain();
        r
    }

    fn applied_data(&self, id: NodeId) -> Vec<String> {
        self.applied
            .get(&id)
            .map(|v| {
                v.iter()
                    .filter(|e| !e.data.is_empty())
                    .map(|e| String::from_utf8_lossy(&e.data).into_owned())
                    .collect()
            })
            .unwrap_or_default()
    }
}

#[test]
fn a_single_node_elects_itself_and_commits_alone() {
    let mut net = Net::new(1);
    net.tick(25);
    assert_eq!(net.leaders(), vec![1]);
    net.propose(1, "a");
    assert_eq!(net.applied_data(1), vec!["a"]);
}

#[test]
fn three_nodes_elect_one_leader_and_replicate() {
    let mut net = Net::new(3);
    let leader = net.elect();
    net.propose(leader, "x");
    net.propose(leader, "y");
    net.tick(5);
    for id in 1..=3 {
        assert_eq!(net.applied_data(id), vec!["x", "y"], "node {id}");
    }
}

#[test]
fn a_partitioned_node_does_not_inflate_terms_thanks_to_pre_vote() {
    let mut net = Net::new(3);
    let leader = net.elect();
    let term = net.nodes[&leader].term();
    let loner = (1..=3).find(|&i| i != leader).unwrap();
    net.isolated.insert(loner);
    net.tick(200);
    assert_eq!(
        net.nodes[&loner].term(),
        term,
        "an isolated node must not raise its term"
    );
    assert_eq!(net.nodes[&loner].role(), Role::PreCandidate);
    net.isolated.clear();
    net.tick(30);
    assert_eq!(
        net.leaders(),
        vec![leader],
        "rejoining must not depose the leader"
    );
    assert_eq!(net.nodes[&leader].term(), term);
}

#[test]
fn a_leader_cut_off_from_the_majority_steps_down() {
    let mut net = Net::new(3);
    let leader = net.elect();
    net.isolated.insert(leader);
    net.tick(40);
    assert_ne!(
        net.nodes[&leader].role(),
        Role::Leader,
        "check-quorum must depose it"
    );
    let new_leader = net.elect();
    assert_ne!(new_leader, leader);
}

#[test]
fn read_index_is_answered_only_after_a_quorum_confirms_leadership() {
    let mut net = Net::new(3);
    let leader = net.elect();
    net.tick(3);
    net.nodes.get_mut(&leader).unwrap().read_index(7);
    net.drain();
    assert_eq!(net.reads.len(), 1);
    assert_eq!(net.reads[0].1.id, 7);

    // Now cut the leader off: a read it receives must never be answered.
    net.reads.clear();
    net.isolated.insert(leader);
    net.nodes.get_mut(&leader).unwrap().read_index(8);
    net.drain();
    assert!(net.reads.is_empty(), "a read was answered without a quorum");
    net.tick(40);
    assert!(net.reads.is_empty());
    assert!(
        net.failed_reads
            .iter()
            .any(|&(n, id)| n == leader && id == 8),
        "the read should fail once the leader steps down"
    );
}

#[test]
fn read_index_on_a_follower_fails_with_a_hint() {
    let mut net = Net::new(3);
    let leader = net.elect();
    net.tick(5);
    let follower = (1..=3).find(|&i| i != leader).unwrap();
    net.nodes.get_mut(&follower).unwrap().read_index(1);
    let ready = net.nodes.get_mut(&follower).unwrap().take_ready();
    assert_eq!(ready.failed_reads, vec![(1, Some(leader))]);
}

#[test]
fn a_conflicting_uncommitted_suffix_is_replaced() {
    let mut net = Net::new(3);
    let old = net.elect();
    net.tick(3);
    // The old leader is cut off and keeps accepting entries nobody will ever commit.
    net.isolated.insert(old);
    for i in 0..3 {
        net.propose(old, &format!("lost{i}"));
    }
    let new = net.elect();
    net.propose(new, "kept");
    net.tick(3);
    net.isolated.clear();
    net.tick(30);
    for id in 1..=3 {
        assert_eq!(net.applied_data(id), vec!["kept"], "node {id}");
    }
}

#[test]
fn a_node_behind_the_compacted_log_is_caught_up_by_snapshot() {
    let mut net = Net::new(3);
    let leader = net.elect();
    let lagging = (1..=3).find(|&i| i != leader).unwrap();
    net.isolated.insert(lagging);
    for i in 0..10 {
        net.propose(leader, &format!("e{i}"));
    }
    net.tick(3);
    let applied = net.nodes[&leader].status().applied;
    net.nodes
        .get_mut(&leader)
        .unwrap()
        .compact(applied, Bytes::from_static(b"STATE@10"));
    assert_eq!(net.nodes[&leader].status().snapshot_index, applied);
    net.isolated.clear();
    net.tick(30);
    let st = net.nodes[&lagging].status();
    assert_eq!(
        st.snapshot_index, applied,
        "the follower should have installed the snapshot"
    );
    assert_eq!(st.commit, net.nodes[&leader].status().commit);
    net.propose(leader, "after");
    net.tick(5);
    assert!(net.applied_data(lagging).contains(&"after".to_owned()));
}

#[test]
fn a_node_with_a_stale_log_cannot_win_an_election() {
    let mut net = Net::new(3);
    let leader = net.elect();
    let stale = (1..=3).find(|&i| i != leader).unwrap();
    net.isolated.insert(stale);
    net.propose(leader, "committed");
    net.tick(3);
    net.isolated.clear();
    net.isolated.insert(leader);
    // Only the stale node and the up-to-date follower can talk; the stale one must not win.
    net.tick(100);
    assert_ne!(net.nodes[&stale].role(), Role::Leader);
    let fresh = (1..=3).find(|&i| i != leader && i != stale).unwrap();
    assert_eq!(net.nodes[&fresh].role(), Role::Leader);
}

#[test]
fn a_vote_is_granted_once_per_term() {
    let mut r = Raft::new(
        Config::new(1, vec![1, 2, 3]),
        HardState::default(),
        None,
        Vec::new(),
    )
    .unwrap();
    let ask = |from| Message {
        from,
        to: 1,
        term: 5,
        body: Body::Vote {
            last_index: 0,
            last_term: 0,
        },
    };
    r.step(ask(2));
    r.step(ask(3));
    r.step(ask(2));
    let ready = r.take_ready();
    let granted: Vec<(NodeId, bool)> = ready
        .messages
        .iter()
        .map(|m| (m.to, matches!(m.body, Body::VoteResp { granted: true })))
        .collect();
    assert_eq!(granted, vec![(2, true), (3, false), (2, true)]);
    assert_eq!(
        ready.hard_state,
        Some(HardState {
            term: 5,
            vote: Some(2)
        })
    );
}

#[test]
fn messages_from_strangers_and_garbage_indexes_are_ignored() {
    let mut r = Raft::new(
        Config::new(1, vec![1, 2, 3]),
        HardState::default(),
        None,
        Vec::new(),
    )
    .unwrap();
    for body in [
        Body::Append {
            prev_index: u64::MAX,
            prev_term: 1,
            commit: u64::MAX,
            entries: vec![Entry {
                term: 1,
                index: 5,
                data: Bytes::new(),
            }],
            seq: 0,
        },
        Body::Append {
            prev_index: 0,
            prev_term: 0,
            commit: u64::MAX,
            entries: vec![Entry {
                term: 0,
                index: 1,
                data: Bytes::new(),
            }],
            seq: 0,
        },
        Body::AppendResp {
            success: true,
            match_index: u64::MAX,
            hint: u64::MAX,
            seq: u64::MAX,
        },
    ] {
        r.step(Message {
            from: 2,
            to: 1,
            term: 1,
            body: body.clone(),
        });
        r.step(Message {
            from: 9,
            to: 1,
            term: 1,
            body,
        });
    }
    assert_eq!(r.status().commit, 0);
}

#[test]
fn invalid_configs_are_rejected() {
    let bad = |c: Config| Raft::new(c, HardState::default(), None, Vec::new()).is_err();
    assert!(bad(Config::new(0, vec![0, 1])));
    assert!(bad(Config::new(4, vec![1, 2, 3])));
    assert!(bad(Config::new(1, vec![1, 1, 2])));
    let mut c = Config::new(1, vec![1]);
    c.election_ticks = 3;
    c.heartbeat_ticks = 3;
    assert!(bad(c));
}

// ----- figure 8 of the Raft paper ---------------------------------------------------------------

fn data_entry(term: Term, index: Index, text: &str) -> Entry {
    Entry {
        term,
        index,
        data: Bytes::copy_from_slice(text.as_bytes()),
    }
}

/// What the figure 8 schedule did.
struct Figure8 {
    /// Entries node 1 had been told to apply right after node 3 stored the old entry.
    node1_committed: Vec<(Index, Term)>,
    /// The term node 3 ends up holding at index 2, after a different leader overwrote it.
    node3_term_at_2: Option<Term>,
}

/// The schedule from figure 8 of the Raft paper, step by step, on five nodes.
///
/// Index 1 (term 1) is on every node. Index 2 was written in term 2 by node 1 and reached node 2
/// only. Node 5 holds a different entry at index 2, from term 3. Node 1 is elected again in
/// term 4, appends its no-op at index 3 and replicates. Node 2 acknowledges everything up to 3.
/// Node 3 is missing index 2, so node 1 sends it that entry on its own (one entry per message) and
/// node 3 acknowledges up to 2. At that moment index 2 is stored on nodes 1, 2 and 3, a majority,
/// but it is from term 2 and the leader's term is 4: committing it by counting replicas is the
/// mistake. Node 1 then dies before the entry at index 3 reaches a majority. Node 5, whose last
/// entry is from term 3, wins the next election and overwrites index 2 everywhere it can.
fn figure_8(old_term_commit_defect: bool) -> Figure8 {
    let voters: Vec<NodeId> = (1..=5).collect();
    let make = |id: NodeId, term: Term, entries: Vec<Entry>| {
        let mut cfg = Config::new(id, voters.clone());
        if id == 1 {
            cfg.max_append_bytes = 1;
        }
        #[cfg(feature = "bugs")]
        {
            if old_term_commit_defect {
                cfg.bug = Some(crate::bugs::Bug::CommitOldTerm);
            }
        }
        #[cfg(not(feature = "bugs"))]
        let _ = old_term_commit_defect;
        let hs = HardState {
            term,
            vote: Some(5),
        };
        (id, Raft::new(cfg, hs, None, entries).unwrap())
    };
    let one = data_entry(1, 1, "one");
    let nodes: BTreeMap<NodeId, Raft> = [
        make(1, 3, vec![one.clone(), data_entry(2, 2, "from term 2")]),
        make(2, 3, vec![one.clone(), data_entry(2, 2, "from term 2")]),
        make(3, 3, vec![one.clone()]),
        make(4, 3, vec![one.clone()]),
        make(5, 3, vec![one, data_entry(3, 2, "from term 3")]),
    ]
    .into_iter()
    .collect();
    let mut net = Net::from_nodes(nodes);

    // Node 1 is elected in term 4 by nodes 2 and 3; nodes 4 and 5 are unreachable.
    net.isolated.extend([4, 5]);
    for _ in 0..100 {
        net.entropy = net.entropy.wrapping_add(1);
        let e = net.entropy;
        net.nodes.get_mut(&1).unwrap().tick(e);
        // Stop as soon as the second vote has been counted, before node 1 has replicated anything.
        net.drain_until(|m| {
            m.from == 3 && m.to == 1 && matches!(m.body, Body::VoteResp { granted: true })
        });
        if net.nodes[&1].role() == Role::Leader {
            break;
        }
    }
    assert_eq!(net.nodes[&1].role(), Role::Leader);
    assert_eq!(net.nodes[&1].status().term, 4);

    // Replicate until node 3 has acknowledged index 2, and not one message further.
    net.drain_until(|m| {
        m.from == 3
            && m.to == 1
            && matches!(
                m.body,
                Body::AppendResp {
                    success: true,
                    match_index: 2,
                    ..
                }
            )
    });
    assert_eq!(
        net.nodes[&1].status().last_index,
        3,
        "the no-op is at index 3"
    );
    let ready = net.nodes.get_mut(&1).unwrap().take_ready();
    let node1_committed = ready.committed.iter().map(|e| (e.index, e.term)).collect();

    // Node 1 dies; node 2 is cut off. Nodes 3, 4 and 5 elect node 5, the only one with a term-3 entry.
    net.queue.clear();
    net.isolated.clear();
    net.isolated.extend([1, 2]);
    let leader = net.elect();
    assert_eq!(
        leader, 5,
        "only node 5 has a log that nodes 3 and 4 will vote for"
    );
    net.propose(5, "after");
    net.tick(5);
    let node3_term_at_2 = net.nodes[&3]
        .log_entries()
        .iter()
        .find(|e| e.index == 2)
        .map(|e| e.term);
    Figure8 {
        node1_committed,
        node3_term_at_2,
    }
}

#[test]
fn an_entry_from_an_older_term_is_not_committed_by_counting_replicas() {
    let r = figure_8(false);
    assert!(
        r.node1_committed.iter().all(|&(index, _)| index < 2),
        "node 1 committed an old-term entry: {:?}",
        r.node1_committed
    );
    // Nothing was committed, so replacing the entry at index 2 loses nothing.
    assert_eq!(r.node3_term_at_2, Some(3));
}

/// With the guard removed the same schedule commits the term-2 entry and then loses it.
#[cfg(feature = "bugs")]
#[test]
fn figure_8_loses_a_committed_entry_when_the_term_guard_is_removed() {
    let r = figure_8(true);
    assert!(
        r.node1_committed.contains(&(2, 2)),
        "the defect should commit index 2 from term 2, got {:?}",
        r.node1_committed
    );
    assert_eq!(
        r.node3_term_at_2,
        Some(3),
        "and a later leader overwrites that committed entry"
    );
}
