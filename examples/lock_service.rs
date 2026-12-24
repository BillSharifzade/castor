//! Replicating something other than key-value data: a lock service with fencing tokens.
//!
//! Implementing `StateMachine` is all it takes to get Raft, the durable log, snapshots and
//! linearizable reads. The same file gives the service a sequential model and a workload,
//! which is all the simulator needs to crash it, partition it and check its history.
//!
//!     cargo run --release --example lock_service -- 200
//!
//! runs 200 seeds and reports whether every history was linearizable.

use std::collections::BTreeMap;

use castor::lin::Model;
use castor::sim::rng::Rng;
use castor::sim::{self, Request, SimConfig, Workload};
use castor::sm::{RestoreError, StateMachine};

const LOCKS: u8 = 2;
const OWNERS: u8 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    /// Take the lock for `owner` if it is free.
    Acquire { lock: u8, owner: u8 },
    /// Release the lock if `owner` holds it.
    Release { lock: u8, owner: u8 },
    /// Who holds the lock?
    Holder { lock: u8 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ret {
    /// The lock was granted with this fencing token. Tokens only ever grow.
    Granted(u64),
    /// The lock is held by this owner.
    Held(u8),
    Released,
    NotHeld,
    Free,
}

/// The service itself: for each lock, the current holder and the last token handed out.
#[derive(Default)]
struct LockService {
    locks: BTreeMap<u8, (Option<u8>, u64)>,
}

impl LockService {
    fn execute(&mut self, op: Op) -> Ret {
        match op {
            Op::Acquire { lock, owner } => {
                let entry = self.locks.entry(lock).or_default();
                match entry.0 {
                    Some(holder) => Ret::Held(holder),
                    None => {
                        entry.0 = Some(owner);
                        entry.1 += 1;
                        Ret::Granted(entry.1)
                    }
                }
            }
            Op::Release { lock, owner } => {
                let entry = self.locks.entry(lock).or_default();
                if entry.0 == Some(owner) {
                    entry.0 = None;
                    Ret::Released
                } else {
                    Ret::NotHeld
                }
            }
            Op::Holder { lock } => match self.locks.get(&lock).and_then(|e| e.0) {
                Some(h) => Ret::Held(h),
                None => Ret::Free,
            },
        }
    }
}

fn encode_op(op: Op) -> Vec<u8> {
    match op {
        Op::Acquire { lock, owner } => vec![1, lock, owner],
        Op::Release { lock, owner } => vec![2, lock, owner],
        Op::Holder { lock } => vec![3, lock, 0],
    }
}

fn decode_op(b: &[u8]) -> Option<Op> {
    match *b {
        [1, lock, owner] => Some(Op::Acquire { lock, owner }),
        [2, lock, owner] => Some(Op::Release { lock, owner }),
        [3, lock, _] => Some(Op::Holder { lock }),
        _ => None,
    }
}

fn encode_ret(r: Ret) -> Vec<u8> {
    match r {
        Ret::Granted(t) => [&[1u8][..], &t.to_le_bytes()].concat(),
        Ret::Held(o) => vec![2, o],
        Ret::Released => vec![3],
        Ret::NotHeld => vec![4],
        Ret::Free => vec![5],
    }
}

fn decode_ret(b: &[u8]) -> Option<Ret> {
    match *b {
        [1, a, b2, c, d, e, f, g, h] => {
            Some(Ret::Granted(u64::from_le_bytes([a, b2, c, d, e, f, g, h])))
        }
        [2, o] => Some(Ret::Held(o)),
        [3] => Some(Ret::Released),
        [4] => Some(Ret::NotHeld),
        [5] => Some(Ret::Free),
        _ => None,
    }
}

impl StateMachine for LockService {
    fn apply(&mut self, command: &[u8]) -> Vec<u8> {
        // An undecodable command must give every replica the same answer.
        encode_ret(decode_op(command).map_or(Ret::NotHeld, |op| self.execute(op)))
    }

    fn query(&self, query: &[u8]) -> Vec<u8> {
        match decode_op(query) {
            Some(Op::Holder { lock }) => {
                encode_ret(match self.locks.get(&lock).and_then(|e| e.0) {
                    Some(h) => Ret::Held(h),
                    None => Ret::Free,
                })
            }
            _ => encode_ret(Ret::NotHeld),
        }
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for (lock, (holder, token)) in &self.locks {
            out.extend_from_slice(&[*lock, holder.map_or(0, |h| h + 1)]);
            out.extend_from_slice(&token.to_le_bytes());
        }
        out
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), RestoreError> {
        let mut locks = BTreeMap::new();
        for rec in snapshot.chunks(10) {
            let [lock, holder, t @ ..] = rec else {
                return Err(RestoreError("short record".into()));
            };
            let token: [u8; 8] = t
                .try_into()
                .map_err(|_| RestoreError("short record".into()))?;
            locks.insert(*lock, (holder.checked_sub(1), u64::from_le_bytes(token)));
        }
        self.locks = locks;
        Ok(())
    }
}

/// The sequential specification the simulator checks histories against: the service itself,
/// one lock at a time.
struct LockModel;

impl Model for LockModel {
    type Op = Op;
    type Ret = Ret;
    type State = (Option<u8>, u64);

    fn init() -> Self::State {
        (None, 0)
    }

    fn step(state: &Self::State, op: &Op) -> (Self::State, Ret) {
        let mut svc = LockService::default();
        svc.locks.insert(0, *state);
        let ret = match *op {
            Op::Acquire { owner, .. } => svc.execute(Op::Acquire { lock: 0, owner }),
            Op::Release { owner, .. } => svc.execute(Op::Release { lock: 0, owner }),
            Op::Holder { .. } => svc.execute(Op::Holder { lock: 0 }),
        };
        (svc.locks.get(&0).copied().unwrap_or_default(), ret)
    }

    fn partition(op: &Op) -> u64 {
        match *op {
            Op::Acquire { lock, .. } | Op::Release { lock, .. } | Op::Holder { lock } => {
                u64::from(lock)
            }
        }
    }
}

struct LockWorkload;

impl Workload for LockWorkload {
    type Sm = LockService;
    type Model = LockModel;

    fn new_sm(&self) -> LockService {
        LockService::default()
    }

    fn generate(&self, rng: &mut Rng) -> Op {
        let lock = rng.below(u64::from(LOCKS)) as u8;
        let owner = rng.below(u64::from(OWNERS)) as u8;
        match rng.below(10) {
            0..=3 => Op::Acquire { lock, owner },
            4..=6 => Op::Release { lock, owner },
            _ => Op::Holder { lock },
        }
    }

    fn request(&self, op: &Op) -> Request {
        match op {
            Op::Holder { .. } => Request::Read(encode_op(*op)),
            _ => Request::Write(encode_op(*op)),
        }
    }

    fn response(&self, _op: &Op, reply: &[u8]) -> Result<Ret, String> {
        decode_ret(reply).ok_or_else(|| format!("undecodable reply {reply:?}"))
    }
}

fn main() {
    let seeds: u64 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);
    let mut failures = 0;
    let mut ops = 0;
    for seed in 0..seeds {
        let out = sim::run(seed, &SimConfig::from_seed(seed), &LockWorkload);
        ops += out.stats.history_ops;
        if let Some(v) = out.violation {
            failures += 1;
            println!("seed {seed}: {}: {}", v.kind.name(), v.detail);
        }
    }
    println!("{seeds} seeds, {ops} lock operations checked, {failures} failures");
    if failures > 0 {
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lock_service_survives_the_simulator() {
        for seed in 0..15 {
            let out = sim::run(seed, &SimConfig::from_seed(seed), &LockWorkload);
            assert!(out.violation.is_none(), "seed {seed}: {:?}", out.violation);
        }
    }

    #[test]
    fn fencing_tokens_grow_and_snapshots_restore() {
        let mut s = LockService::default();
        let grant = |s: &mut LockService, owner| {
            decode_ret(&s.apply(&encode_op(Op::Acquire { lock: 0, owner }))).unwrap()
        };
        assert_eq!(grant(&mut s, 1), Ret::Granted(1));
        assert_eq!(grant(&mut s, 2), Ret::Held(1));
        s.apply(&encode_op(Op::Release { lock: 0, owner: 1 }));
        let mut copy = LockService::default();
        copy.restore(&s.snapshot()).unwrap();
        assert_eq!(grant(&mut copy, 2), Ret::Granted(2));
        assert!(copy.restore(&[1, 2, 3]).is_err());
    }
}
