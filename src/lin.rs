//! A linearizability checker.
//!
//! The Wing and Gong search with the memoisation of Lowe: depth-first over the
//! orders in which concurrent operations could have taken effect, caching every
//! `(set of linearised operations, model state)` pair already explored. Histories
//! are split by [`Model::partition`] first, so operations on different keys are
//! checked independently.
//!
//! An operation that never returned (a timeout or crash) is treated as pending
//! forever: it may take effect at any point after its invocation, with any result,
//! or not at all.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Debug;
use std::hash::Hash;

/// A sequential specification.
pub trait Model {
    /// An operation.
    type Op: Clone + Debug;
    /// What an operation returns.
    type Ret: Clone + Debug + PartialEq;
    /// The abstract state.
    type State: Clone + Eq + Hash + Debug;

    /// The state before any operation.
    fn init() -> Self::State;
    /// Apply `op` to `state`, giving the next state and what the operation returns.
    fn step(state: &Self::State, op: &Self::Op) -> (Self::State, Self::Ret);
    /// Operations with different partitions never interact and are checked separately.
    fn partition(_op: &Self::Op) -> u64 {
        0
    }
}

/// One operation in a history.
#[derive(Clone, Debug)]
pub struct Event<Op, Ret> {
    /// Who issued it.
    pub client: usize,
    /// The operation.
    pub op: Op,
    /// Logical time of the invocation. Unique across the history.
    pub invoke: u64,
    /// Logical time and result of the response; `None` if it never returned.
    pub complete: Option<(u64, Ret)>,
}

/// Limits on the search.
#[derive(Clone, Copy, Debug)]
pub struct Budget {
    /// Most search steps for the whole history.
    pub max_steps: u64,
    /// Most cached states for one partition.
    pub max_cache: usize,
    /// Most memory, in bytes, the cached states of one partition may take. Each cached state holds
    /// a bit set with one bit per operation, so long histories need a byte limit as well.
    pub max_cache_bytes: usize,
}

impl Default for Budget {
    fn default() -> Budget {
        Budget {
            max_steps: 20_000_000,
            max_cache: 1_000_000,
            max_cache_bytes: 64 << 20,
        }
    }
}

/// The verdict.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Some legal order explains every operation.
    Linearizable,
    /// No legal order exists.
    NotLinearizable {
        /// The partition that failed.
        partition: u64,
        /// Operations of that partition that could not be placed in the furthest attempt, as text.
        stuck: Vec<String>,
        /// How many operations the furthest attempt did place.
        placed: usize,
    },
    /// The search budget ran out before an answer.
    Unknown,
}

/// Verdict plus effort.
#[derive(Clone, Debug)]
pub struct Report {
    /// Result.
    pub verdict: Verdict,
    /// Operations checked.
    pub ops: usize,
    /// Independent partitions.
    pub partitions: usize,
    /// Search steps taken.
    pub steps: u64,
}

type Ev<M> = Event<<M as Model>::Op, <M as Model>::Ret>;

const NIL: usize = usize::MAX;

struct Node {
    op: usize,
    is_call: bool,
    matching: usize,
    prev: usize,
    next: usize,
}

/// Check `history` against model `M`.
pub fn check<M: Model>(history: &[Event<M::Op, M::Ret>], budget: Budget) -> Report {
    let mut parts: BTreeMap<u64, Vec<&Ev<M>>> = BTreeMap::new();
    for e in history {
        parts.entry(M::partition(&e.op)).or_default().push(e);
    }
    let mut steps = 0u64;
    let mut verdict = Verdict::Linearizable;
    for (&key, events) in &parts {
        match check_partition::<M>(key, events, &budget, &mut steps) {
            Verdict::Linearizable => {}
            v @ Verdict::NotLinearizable { .. } => {
                verdict = v;
                break;
            }
            Verdict::Unknown => verdict = Verdict::Unknown,
        }
    }
    Report {
        verdict,
        ops: history.len(),
        partitions: parts.len(),
        steps,
    }
}

fn check_partition<M: Model>(
    key: u64,
    events: &[&Event<M::Op, M::Ret>],
    budget: &Budget,
    steps: &mut u64,
) -> Verdict {
    let n = events.len();
    let mut timeline: Vec<(u64, bool, usize)> = Vec::with_capacity(2 * n);
    for (i, e) in events.iter().enumerate() {
        timeline.push((e.invoke, true, i));
        timeline.push((e.complete.as_ref().map_or(u64::MAX, |c| c.0), false, i));
    }
    timeline.sort_by_key(|&(t, is_call, i)| (t, !is_call, i));

    // Node 0 is the list head; node k+1 is timeline[k].
    let mut nodes: Vec<Node> = Vec::with_capacity(2 * n + 1);
    nodes.push(Node {
        op: NIL,
        is_call: false,
        matching: NIL,
        prev: NIL,
        next: if n == 0 { NIL } else { 1 },
    });
    let mut call_node = vec![0usize; n];
    for (k, &(_, is_call, op)) in timeline.iter().enumerate() {
        let id = k + 1;
        nodes.push(Node {
            op,
            is_call,
            matching: NIL,
            prev: k,
            next: if id == 2 * n { NIL } else { id + 1 },
        });
        if is_call {
            if let Some(c) = call_node.get_mut(op) {
                *c = id;
            }
        } else if let Some(&c) = call_node.get(op)
            && let Some(cn) = nodes.get_mut(c)
        {
            cn.matching = id;
        }
    }

    let words = n.div_ceil(64).max(1);
    let mut linearised = vec![0u64; words];
    let mut cache: HashSet<(Vec<u64>, M::State)> = HashSet::new();
    let cache_limit = budget
        .max_cache
        .min(budget.max_cache_bytes / (words * 8 + 96));
    let mut stack: Vec<(usize, M::State)> = Vec::new();
    let mut state = M::init();
    let mut best = 0usize;
    let mut best_set = linearised.clone();
    let mut entry = nodes.first().map_or(NIL, |h| h.next);

    let unlink = |nodes: &mut Vec<Node>, id: usize| {
        let (p, nx) = nodes.get(id).map_or((NIL, NIL), |x| (x.prev, x.next));
        if let Some(pn) = nodes.get_mut(p) {
            pn.next = nx;
        }
        if let Some(nn) = nodes.get_mut(nx) {
            nn.prev = p;
        }
    };
    let relink = |nodes: &mut Vec<Node>, id: usize| {
        let (p, nx) = nodes.get(id).map_or((NIL, NIL), |x| (x.prev, x.next));
        if let Some(pn) = nodes.get_mut(p) {
            pn.next = id;
        }
        if let Some(nn) = nodes.get_mut(nx) {
            nn.prev = id;
        }
    };

    while nodes.first().is_some_and(|h| h.next != NIL) {
        *steps += 1;
        if *steps > budget.max_steps || cache.len() > cache_limit {
            return Verdict::Unknown;
        }
        let Some(cur) = nodes.get(entry) else {
            return Verdict::Unknown;
        };
        let (op_idx, is_call, matching, next) = (cur.op, cur.is_call, cur.matching, cur.next);
        if is_call {
            let Some(ev) = events.get(op_idx) else {
                return Verdict::Unknown;
            };
            let (new_state, ret) = M::step(&state, &ev.op);
            let ok = ev.complete.as_ref().is_none_or(|c| c.1 == ret);
            if ok {
                let mut next_set = linearised.clone();
                if let Some(w) = next_set.get_mut(op_idx / 64) {
                    *w |= 1 << (op_idx % 64);
                }
                if cache.insert((next_set.clone(), new_state.clone())) {
                    stack.push((entry, state));
                    state = new_state;
                    linearised = next_set;
                    let placed = stack.len();
                    if placed > best {
                        best = placed;
                        best_set.clone_from(&linearised);
                    }
                    unlink(&mut nodes, entry);
                    unlink(&mut nodes, matching);
                    entry = nodes.first().map_or(NIL, |h| h.next);
                    continue;
                }
            }
            entry = next;
        } else {
            let Some((c, prev_state)) = stack.pop() else {
                let stuck = events
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| best_set.get(i / 64).is_some_and(|w| w >> (i % 64) & 1 == 0))
                    .take(8)
                    .map(|(_, e)| describe(e))
                    .collect();
                return Verdict::NotLinearizable {
                    partition: key,
                    stuck,
                    placed: best,
                };
            };
            state = prev_state;
            let Some(cn) = nodes.get(c) else {
                return Verdict::Unknown;
            };
            let (op, ret_node) = (cn.op, cn.matching);
            if let Some(w) = linearised.get_mut(op / 64) {
                *w &= !(1 << (op % 64));
            }
            relink(&mut nodes, ret_node);
            relink(&mut nodes, c);
            entry = nodes.get(c).map_or(NIL, |x| x.next);
        }
    }
    Verdict::Linearizable
}

fn describe<Op: Debug, Ret: Debug>(e: &Event<Op, Ret>) -> String {
    match &e.complete {
        Some((t, r)) => format!(
            "client {} {:?} -> {:?}  [{}..{}]",
            e.client, e.op, r, e.invoke, t
        ),
        None => format!(
            "client {} {:?} -> (no response)  [{}..]",
            e.client, e.op, e.invoke
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A register with read, write and compare-and-set.
    struct Register;

    #[derive(Clone, Debug)]
    enum Op {
        Read,
        Write(i64),
        Cas(i64, i64),
    }

    #[derive(Clone, Debug, PartialEq)]
    enum Ret {
        Value(i64),
        Ok,
        Bool(bool),
    }

    impl Model for Register {
        type Op = Op;
        type Ret = Ret;
        type State = i64;
        fn init() -> i64 {
            0
        }
        fn step(s: &i64, op: &Op) -> (i64, Ret) {
            match *op {
                Op::Read => (*s, Ret::Value(*s)),
                Op::Write(v) => (v, Ret::Ok),
                Op::Cas(from, to) => {
                    if *s == from {
                        (to, Ret::Bool(true))
                    } else {
                        (*s, Ret::Bool(false))
                    }
                }
            }
        }
    }

    fn ev(client: usize, op: Op, invoke: u64, complete: Option<(u64, Ret)>) -> Event<Op, Ret> {
        Event {
            client,
            op,
            invoke,
            complete,
        }
    }

    fn verdict(h: &[Event<Op, Ret>]) -> Verdict {
        check::<Register>(h, Budget::default()).verdict
    }

    #[test]
    fn sequential_history_is_linearizable() {
        let h = vec![
            ev(0, Op::Write(1), 1, Some((2, Ret::Ok))),
            ev(0, Op::Read, 3, Some((4, Ret::Value(1)))),
        ];
        assert_eq!(verdict(&h), Verdict::Linearizable);
    }

    #[test]
    fn stale_read_after_completed_write_is_rejected() {
        let h = vec![
            ev(0, Op::Write(1), 1, Some((2, Ret::Ok))),
            ev(1, Op::Read, 3, Some((4, Ret::Value(0)))),
        ];
        assert!(matches!(verdict(&h), Verdict::NotLinearizable { .. }));
    }

    #[test]
    fn concurrent_write_may_be_seen_or_not() {
        for seen in [0, 1] {
            let h = vec![
                ev(0, Op::Write(1), 1, Some((10, Ret::Ok))),
                ev(1, Op::Read, 2, Some((3, Ret::Value(seen)))),
            ];
            assert_eq!(
                verdict(&h),
                Verdict::Linearizable,
                "read of {seen} overlapping a write"
            );
        }
    }

    #[test]
    fn reads_may_not_go_back_in_time() {
        let h = vec![
            ev(0, Op::Write(1), 1, Some((20, Ret::Ok))),
            ev(1, Op::Read, 2, Some((3, Ret::Value(1)))),
            ev(1, Op::Read, 4, Some((5, Ret::Value(0)))),
        ];
        assert!(matches!(verdict(&h), Verdict::NotLinearizable { .. }));
    }

    #[test]
    fn value_nobody_wrote_is_rejected() {
        let h = vec![ev(0, Op::Read, 1, Some((2, Ret::Value(7))))];
        assert!(matches!(verdict(&h), Verdict::NotLinearizable { .. }));
    }

    #[test]
    fn two_cas_cannot_both_win() {
        let h = vec![
            ev(0, Op::Cas(0, 1), 1, Some((10, Ret::Bool(true)))),
            ev(1, Op::Cas(0, 2), 2, Some((9, Ret::Bool(true)))),
        ];
        assert!(matches!(verdict(&h), Verdict::NotLinearizable { .. }));
        let h = vec![
            ev(0, Op::Cas(0, 1), 1, Some((10, Ret::Bool(true)))),
            ev(1, Op::Cas(0, 2), 2, Some((9, Ret::Bool(false)))),
        ];
        assert_eq!(verdict(&h), Verdict::Linearizable);
    }

    #[test]
    fn a_write_that_never_returned_may_or_may_not_have_happened() {
        for seen in [0, 5] {
            let h = vec![
                ev(0, Op::Write(5), 1, None),
                ev(1, Op::Read, 10, Some((11, Ret::Value(seen)))),
            ];
            assert_eq!(verdict(&h), Verdict::Linearizable);
        }
        // Once seen, it stays: a later read cannot revert to the old value.
        let h = vec![
            ev(0, Op::Write(5), 1, None),
            ev(1, Op::Read, 10, Some((11, Ret::Value(5)))),
            ev(1, Op::Read, 12, Some((13, Ret::Value(0)))),
        ];
        assert!(matches!(verdict(&h), Verdict::NotLinearizable { .. }));
    }

    #[test]
    fn classic_non_linearizable_history_from_the_literature() {
        // Two overlapping writes and two readers that see them in opposite orders.
        let h = vec![
            ev(0, Op::Write(1), 1, Some((10, Ret::Ok))),
            ev(1, Op::Write(2), 2, Some((11, Ret::Ok))),
            ev(2, Op::Read, 3, Some((4, Ret::Value(1)))),
            ev(2, Op::Read, 5, Some((6, Ret::Value(2)))),
            ev(3, Op::Read, 3, Some((4, Ret::Value(2)))),
            ev(3, Op::Read, 5, Some((6, Ret::Value(1)))),
        ];
        let mut h = h;
        // Make the invocation times unique, as the checker requires.
        for (i, e) in h.iter_mut().enumerate() {
            e.invoke = e.invoke * 10 + i as u64;
            if let Some(c) = e.complete.as_mut() {
                c.0 = c.0 * 10 + 9;
            }
        }
        assert!(matches!(verdict(&h), Verdict::NotLinearizable { .. }));
    }

    /// A history produced by a real register: each operation takes effect at one instant inside its interval.
    fn generate(seed: u64, ops: usize, clients: usize) -> Vec<Event<Op, Ret>> {
        let mut rng = crate::sim::rng::Rng::new(seed);
        let mut reg = 0i64;
        let mut clock = 0u64;
        // (client, op, invoke, effect_at, complete, ret)
        let mut open: Vec<Option<(Op, u64)>> = vec![None; clients];
        let mut effects: Vec<Option<(usize, Ret)>> = vec![None; clients];
        let mut out = Vec::new();
        let mut started = 0;
        while started < ops || open.iter().any(Option::is_some) {
            clock += 1;
            let c = rng.below(clients as u64) as usize;
            match (open[c].clone(), effects[c].clone()) {
                (None, _) if started < ops => {
                    let op = match rng.below(3) {
                        0 => Op::Read,
                        1 => Op::Write(rng.below(5) as i64),
                        _ => Op::Cas(rng.below(5) as i64, rng.below(5) as i64),
                    };
                    open[c] = Some((op, clock));
                    started += 1;
                }
                (Some((op, _)), None) => {
                    let (next, ret) = Register::step(&reg, &op);
                    reg = next;
                    effects[c] = Some((0, ret));
                }
                (Some((op, invoke)), Some((_, ret))) => {
                    out.push(Event {
                        client: c,
                        op,
                        invoke,
                        complete: Some((clock, ret)),
                    });
                    open[c] = None;
                    effects[c] = None;
                }
                _ => {}
            }
        }
        out
    }

    #[test]
    fn histories_from_a_real_register_are_always_accepted() {
        for seed in 0..200 {
            let h = generate(seed, 40, 4);
            assert_eq!(verdict(&h), Verdict::Linearizable, "seed {seed}");
        }
    }

    #[test]
    fn corrupting_one_read_of_a_real_history_is_usually_rejected_and_never_crashes() {
        let mut rejected = 0;
        let mut tried = 0;
        for seed in 0..200 {
            let mut h = generate(seed, 40, 4);
            if let Some(e) = h.iter_mut().find(|e| matches!(e.op, Op::Read)) {
                e.complete = e.complete.take().map(|(t, _)| (t, Ret::Value(99)));
                tried += 1;
                // 99 is never written, so no order can explain this read.
                if matches!(verdict(&h), Verdict::NotLinearizable { .. }) {
                    rejected += 1;
                }
            }
        }
        assert_eq!(
            rejected, tried,
            "a read of a value nobody wrote must always be rejected"
        );
    }

    #[test]
    fn budget_exhaustion_is_reported_as_unknown() {
        let h: Vec<_> = (0..12)
            .map(|i| ev(i, Op::Write(i as i64), i as u64 + 1, None))
            .collect();
        let r = check::<Register>(
            &h,
            Budget {
                max_steps: 3,
                max_cache: 10,
                max_cache_bytes: 1 << 20,
            },
        );
        assert_eq!(r.verdict, Verdict::Unknown);
    }

    #[test]
    fn many_concurrent_unfinished_writes_stay_tractable() {
        let mut h: Vec<_> = (0..14)
            .map(|i| ev(i, Op::Write(i as i64), i as u64 + 1, None))
            .collect();
        h.push(ev(99, Op::Read, 100, Some((101, Ret::Value(3)))));
        assert_eq!(verdict(&h), Verdict::Linearizable);
    }
}
