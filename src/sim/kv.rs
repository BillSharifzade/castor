//! The key-value workload and its sequential model.

use std::collections::BTreeMap;

use bytes::Bytes;

use super::rng::Rng;
use super::{Request, Workload};
use crate::kv::{KvCommand, KvQuery, KvReply, KvStore, SetCond};
use crate::lin::Model;

/// A client operation on one key. Values are non-negative integers so `INCR` applies to them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KvOp {
    /// `GET`
    Get(u8),
    /// `SET`
    Set(u8, i64),
    /// `SET NX`
    SetNx(u8, i64),
    /// `INCRBY`
    Incr(u8, i64),
    /// `DEL`
    Del(u8),
}

/// What an operation returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KvRet {
    /// `+OK`
    Ok,
    /// Null.
    Nil,
    /// Integer reply.
    Int(i64),
    /// Bulk reply holding an integer.
    Val(i64),
}

/// A register per key.
#[derive(Debug)]
pub struct KvModel;

impl Model for KvModel {
    type Op = KvOp;
    type Ret = KvRet;
    type State = Option<i64>;

    fn init() -> Option<i64> {
        None
    }

    fn step(s: &Option<i64>, op: &KvOp) -> (Option<i64>, KvRet) {
        match *op {
            KvOp::Get(_) => (*s, s.map_or(KvRet::Nil, KvRet::Val)),
            KvOp::Set(_, v) => (Some(v), KvRet::Ok),
            KvOp::SetNx(_, v) => match s {
                Some(_) => (*s, KvRet::Nil),
                None => (Some(v), KvRet::Ok),
            },
            KvOp::Incr(_, by) => {
                let n = s.unwrap_or(0) + by;
                (Some(n), KvRet::Int(n))
            }
            KvOp::Del(_) => (None, KvRet::Int(i64::from(s.is_some()))),
        }
    }

    fn partition(op: &KvOp) -> u64 {
        match *op {
            KvOp::Get(k)
            | KvOp::Set(k, _)
            | KvOp::SetNx(k, _)
            | KvOp::Incr(k, _)
            | KvOp::Del(k) => u64::from(k),
        }
    }
}

/// Random single-key operations over a few hot keys, so histories overlap a lot.
#[derive(Clone, Copy, Debug)]
pub struct KvWorkload {
    /// Number of distinct keys.
    pub keys: u8,
}

impl Default for KvWorkload {
    fn default() -> KvWorkload {
        KvWorkload { keys: 4 }
    }
}

fn key_bytes(k: u8) -> Bytes {
    Bytes::from(format!("k{k}"))
}

impl Workload for KvWorkload {
    type Sm = KvStore;
    type Model = KvModel;

    fn new_sm(&self) -> KvStore {
        KvStore::new()
    }

    fn generate(&self, rng: &mut Rng) -> KvOp {
        let k = rng.below(u64::from(self.keys.max(1))) as u8;
        let v = rng.below(1_000_000) as i64;
        match rng.below(100) {
            0..=34 => KvOp::Get(k),
            35..=59 => KvOp::Set(k, v),
            60..=69 => KvOp::SetNx(k, v),
            70..=89 => KvOp::Incr(k, rng.range(1, 5) as i64),
            _ => KvOp::Del(k),
        }
    }

    fn request(&self, op: &KvOp) -> Request {
        match *op {
            KvOp::Get(k) => Request::Read(KvQuery::Get(key_bytes(k)).encode().to_vec()),
            KvOp::Set(k, v) => Request::Write(
                KvCommand::Set {
                    key: key_bytes(k),
                    value: Bytes::from(v.to_string()),
                    cond: SetCond::Always,
                }
                .encode()
                .to_vec(),
            ),
            KvOp::SetNx(k, v) => Request::Write(
                KvCommand::Set {
                    key: key_bytes(k),
                    value: Bytes::from(v.to_string()),
                    cond: SetCond::IfAbsent,
                }
                .encode()
                .to_vec(),
            ),
            KvOp::Incr(k, by) => Request::Write(
                KvCommand::Incr {
                    key: key_bytes(k),
                    by,
                }
                .encode()
                .to_vec(),
            ),
            KvOp::Del(k) => Request::Write(KvCommand::Del(vec![key_bytes(k)]).encode().to_vec()),
        }
    }

    fn response(&self, _op: &KvOp, reply: &[u8]) -> Result<KvRet, String> {
        match KvReply::decode(reply).map_err(|e| e.to_string())? {
            KvReply::Ok => Ok(KvRet::Ok),
            KvReply::Nil => Ok(KvRet::Nil),
            KvReply::Int(i) => Ok(KvRet::Int(i)),
            KvReply::Bulk(b) => std::str::from_utf8(&b)
                .ok()
                .and_then(|s| s.parse().ok())
                .map(KvRet::Val)
                .ok_or_else(|| format!("bulk reply {b:?} is not an integer")),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }
}

/// Replay a sequence of operations on the real store and on the model; used by tests.
pub fn replay_agrees(ops: &[KvOp]) -> bool {
    let w = KvWorkload::default();
    let mut store = KvStore::new();
    let mut model: BTreeMap<u8, Option<i64>> = BTreeMap::new();
    for op in ops {
        let key = KvModel::partition(op) as u8;
        let state = model.get(&key).copied().flatten();
        let (next, expect) = KvModel::step(&state, op);
        model.insert(key, next);
        let got = match w.request(op) {
            Request::Write(c) => crate::sm::StateMachine::apply(&mut store, &c),
            Request::Read(q) => crate::sm::StateMachine::query(&store, &q),
        };
        if w.response(op, &got) != Ok(expect) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn arb_op() -> impl Strategy<Value = KvOp> {
        prop_oneof![
            (0u8..3).prop_map(KvOp::Get),
            (0u8..3, 0i64..100).prop_map(|(k, v)| KvOp::Set(k, v)),
            (0u8..3, 0i64..100).prop_map(|(k, v)| KvOp::SetNx(k, v)),
            (0u8..3, 1i64..5).prop_map(|(k, v)| KvOp::Incr(k, v)),
            (0u8..3).prop_map(KvOp::Del),
        ]
    }

    proptest! {
        #[test]
        fn the_model_and_the_store_agree(ops in proptest::collection::vec(arb_op(), 0..60)) {
            prop_assert!(replay_agrees(&ops));
        }
    }
}
