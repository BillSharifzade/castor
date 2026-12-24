//! The key-value state machine behind the Redis front end.

use std::collections::BTreeMap;

use bytes::{BufMut, Bytes, BytesMut};

use crate::codec::{DecodeError, Reader, put_bytes};
use crate::sm::{RestoreError, StateMachine};

/// Condition on a `SET`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetCond {
    /// Always write.
    Always,
    /// Only if the key does not exist (`NX`).
    IfAbsent,
    /// Only if the key exists (`XX`).
    IfPresent,
}

/// A replicated write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvCommand {
    /// `SET key value [NX|XX]`
    Set {
        /// Key.
        key: Bytes,
        /// Value.
        value: Bytes,
        /// Condition.
        cond: SetCond,
    },
    /// `DEL key [key ...]`
    Del(Vec<Bytes>),
    /// `INCRBY key by` (also `INCR`, `DECR`, `DECRBY`).
    Incr {
        /// Key.
        key: Bytes,
        /// Signed increment.
        by: i64,
    },
    /// `MSET key value [key value ...]`
    MSet(Vec<(Bytes, Bytes)>),
}

/// A read-only request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvQuery {
    /// `GET key`
    Get(Bytes),
    /// `MGET key [key ...]`
    MGet(Vec<Bytes>),
    /// `EXISTS key [key ...]`
    Exists(Vec<Bytes>),
    /// `DBSIZE`
    DbSize,
}

/// Result of a command or query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvReply {
    /// `+OK`
    Ok,
    /// Null bulk string.
    Nil,
    /// Integer.
    Int(i64),
    /// Bulk string.
    Bulk(Bytes),
    /// Array of optional bulk strings.
    Array(Vec<Option<Bytes>>),
    /// Error message without the leading `-`.
    Error(String),
}

const C_SET: u8 = 1;
const C_DEL: u8 = 2;
const C_INCR: u8 = 3;
const C_MSET: u8 = 4;
const Q_GET: u8 = 1;
const Q_MGET: u8 = 2;
const Q_EXISTS: u8 = 3;
const Q_DBSIZE: u8 = 4;
const R_OK: u8 = 1;
const R_NIL: u8 = 2;
const R_INT: u8 = 3;
const R_BULK: u8 = 4;
const R_ARRAY: u8 = 5;
const R_ERROR: u8 = 6;

const NOT_INTEGER: &str = "ERR value is not an integer or out of range";

fn put_keys(out: &mut BytesMut, keys: &[Bytes]) {
    out.put_u32_le(u32::try_from(keys.len()).unwrap_or(u32::MAX));
    for k in keys {
        put_bytes(out, k);
    }
}

fn get_keys(r: &mut Reader) -> Result<Vec<Bytes>, DecodeError> {
    let n = r.u32()? as usize;
    if n > r.remaining() / 4 {
        return Err(DecodeError("key count exceeds payload"));
    }
    (0..n).map(|_| r.bytes()).collect()
}

impl KvCommand {
    /// Serialise for the replicated log.
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::new();
        match self {
            KvCommand::Set { key, value, cond } => {
                out.put_u8(C_SET);
                out.put_u8(match cond {
                    SetCond::Always => 0,
                    SetCond::IfAbsent => 1,
                    SetCond::IfPresent => 2,
                });
                put_bytes(&mut out, key);
                put_bytes(&mut out, value);
            }
            KvCommand::Del(keys) => {
                out.put_u8(C_DEL);
                put_keys(&mut out, keys);
            }
            KvCommand::Incr { key, by } => {
                out.put_u8(C_INCR);
                out.put_i64_le(*by);
                put_bytes(&mut out, key);
            }
            KvCommand::MSet(pairs) => {
                out.put_u8(C_MSET);
                out.put_u32_le(u32::try_from(pairs.len()).unwrap_or(u32::MAX));
                for (k, v) in pairs {
                    put_bytes(&mut out, k);
                    put_bytes(&mut out, v);
                }
            }
        }
        out.freeze()
    }

    /// Parse the output of [`KvCommand::encode`].
    pub fn decode(buf: Bytes) -> Result<KvCommand, DecodeError> {
        let mut r = Reader::new(buf);
        let cmd = match r.u8()? {
            C_SET => {
                let cond = match r.u8()? {
                    0 => SetCond::Always,
                    1 => SetCond::IfAbsent,
                    2 => SetCond::IfPresent,
                    _ => return Err(DecodeError("bad set condition")),
                };
                KvCommand::Set {
                    cond,
                    key: r.bytes()?,
                    value: r.bytes()?,
                }
            }
            C_DEL => KvCommand::Del(get_keys(&mut r)?),
            C_INCR => KvCommand::Incr {
                by: r.i64()?,
                key: r.bytes()?,
            },
            C_MSET => {
                let n = r.u32()? as usize;
                if n > r.remaining() / 8 {
                    return Err(DecodeError("pair count exceeds payload"));
                }
                let mut pairs = Vec::with_capacity(n);
                for _ in 0..n {
                    pairs.push((r.bytes()?, r.bytes()?));
                }
                KvCommand::MSet(pairs)
            }
            _ => return Err(DecodeError("unknown command")),
        };
        r.finish()?;
        Ok(cmd)
    }
}

impl KvQuery {
    /// Serialise.
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::new();
        match self {
            KvQuery::Get(k) => {
                out.put_u8(Q_GET);
                put_bytes(&mut out, k);
            }
            KvQuery::MGet(keys) => {
                out.put_u8(Q_MGET);
                put_keys(&mut out, keys);
            }
            KvQuery::Exists(keys) => {
                out.put_u8(Q_EXISTS);
                put_keys(&mut out, keys);
            }
            KvQuery::DbSize => out.put_u8(Q_DBSIZE),
        }
        out.freeze()
    }

    /// Parse.
    pub fn decode(buf: Bytes) -> Result<KvQuery, DecodeError> {
        let mut r = Reader::new(buf);
        let q = match r.u8()? {
            Q_GET => KvQuery::Get(r.bytes()?),
            Q_MGET => KvQuery::MGet(get_keys(&mut r)?),
            Q_EXISTS => KvQuery::Exists(get_keys(&mut r)?),
            Q_DBSIZE => KvQuery::DbSize,
            _ => return Err(DecodeError("unknown query")),
        };
        r.finish()?;
        Ok(q)
    }
}

impl KvReply {
    /// Serialise.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = BytesMut::new();
        match self {
            KvReply::Ok => out.put_u8(R_OK),
            KvReply::Nil => out.put_u8(R_NIL),
            KvReply::Int(i) => {
                out.put_u8(R_INT);
                out.put_i64_le(*i);
            }
            KvReply::Bulk(b) => {
                out.put_u8(R_BULK);
                put_bytes(&mut out, b);
            }
            KvReply::Array(items) => {
                out.put_u8(R_ARRAY);
                out.put_u32_le(u32::try_from(items.len()).unwrap_or(u32::MAX));
                for it in items {
                    match it {
                        Some(b) => {
                            out.put_u8(1);
                            put_bytes(&mut out, b);
                        }
                        None => out.put_u8(0),
                    }
                }
            }
            KvReply::Error(e) => {
                out.put_u8(R_ERROR);
                put_bytes(&mut out, e.as_bytes());
            }
        }
        out.to_vec()
    }

    /// Parse.
    pub fn decode(buf: &[u8]) -> Result<KvReply, DecodeError> {
        let mut r = Reader::new(Bytes::copy_from_slice(buf));
        let reply = match r.u8()? {
            R_OK => KvReply::Ok,
            R_NIL => KvReply::Nil,
            R_INT => KvReply::Int(r.i64()?),
            R_BULK => KvReply::Bulk(r.bytes()?),
            R_ARRAY => {
                let n = r.u32()? as usize;
                if n > r.remaining() {
                    return Err(DecodeError("array length exceeds payload"));
                }
                let mut items = Vec::with_capacity(n);
                for _ in 0..n {
                    items.push(if r.bool()? { Some(r.bytes()?) } else { None });
                }
                KvReply::Array(items)
            }
            R_ERROR => KvReply::Error(String::from_utf8_lossy(&r.bytes()?).into_owned()),
            _ => return Err(DecodeError("unknown reply")),
        };
        r.finish()?;
        Ok(reply)
    }
}

/// Strict integer parsing, as Redis does: optional `-`, digits, no leading zeros, no spaces.
fn parse_int(b: &[u8]) -> Option<i64> {
    let digits = b.strip_prefix(b"-").unwrap_or(b);
    if digits.is_empty()
        || (digits.len() > 1 && digits.first() == Some(&b'0'))
        || !digits.iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    if b == b"-0" {
        return None;
    }
    std::str::from_utf8(b).ok()?.parse().ok()
}

/// The replicated map. Keys are ordered so snapshots are byte-identical on every replica.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KvStore {
    map: BTreeMap<Bytes, Bytes>,
}

impl KvStore {
    /// An empty store.
    pub fn new() -> KvStore {
        KvStore::default()
    }

    /// Number of keys.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Whether the store is empty.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Execute a write.
    pub fn apply_command(&mut self, cmd: KvCommand) -> KvReply {
        match cmd {
            KvCommand::Set { key, value, cond } => {
                let present = self.map.contains_key(&key);
                let allowed = match cond {
                    SetCond::Always => true,
                    SetCond::IfAbsent => !present,
                    SetCond::IfPresent => present,
                };
                if !allowed {
                    return KvReply::Nil;
                }
                self.map.insert(key, value);
                KvReply::Ok
            }
            KvCommand::Del(keys) => {
                let removed = keys
                    .iter()
                    .filter(|k| self.map.remove(*k).is_some())
                    .count();
                KvReply::Int(removed as i64)
            }
            KvCommand::Incr { key, by } => {
                let current = match self.map.get(&key) {
                    Some(v) => match parse_int(v) {
                        Some(n) => n,
                        None => return KvReply::Error(NOT_INTEGER.into()),
                    },
                    None => 0,
                };
                let Some(next) = current.checked_add(by) else {
                    return KvReply::Error("ERR increment or decrement would overflow".into());
                };
                self.map.insert(key, Bytes::from(next.to_string()));
                KvReply::Int(next)
            }
            KvCommand::MSet(pairs) => {
                for (k, v) in pairs {
                    self.map.insert(k, v);
                }
                KvReply::Ok
            }
        }
    }

    /// Execute a read.
    pub fn run_query(&self, q: &KvQuery) -> KvReply {
        match q {
            KvQuery::Get(k) => self
                .map
                .get(k)
                .map_or(KvReply::Nil, |v| KvReply::Bulk(v.clone())),
            KvQuery::MGet(keys) => {
                KvReply::Array(keys.iter().map(|k| self.map.get(k).cloned()).collect())
            }
            KvQuery::Exists(keys) => {
                KvReply::Int(keys.iter().filter(|k| self.map.contains_key(*k)).count() as i64)
            }
            KvQuery::DbSize => KvReply::Int(self.map.len() as i64),
        }
    }
}

impl StateMachine for KvStore {
    fn apply(&mut self, command: &[u8]) -> Vec<u8> {
        match KvCommand::decode(Bytes::copy_from_slice(command)) {
            Ok(cmd) => self.apply_command(cmd).encode(),
            Err(_) => KvReply::Error("ERR malformed command".into()).encode(),
        }
    }

    fn query(&self, query: &[u8]) -> Vec<u8> {
        match KvQuery::decode(Bytes::copy_from_slice(query)) {
            Ok(q) => self.run_query(&q).encode(),
            Err(_) => KvReply::Error("ERR malformed query".into()).encode(),
        }
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut out = BytesMut::new();
        out.put_u64_le(self.map.len() as u64);
        for (k, v) in &self.map {
            put_bytes(&mut out, k);
            put_bytes(&mut out, v);
        }
        out.to_vec()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), RestoreError> {
        let bad = |e: DecodeError| RestoreError(e.0.to_owned());
        let mut r = Reader::new(Bytes::copy_from_slice(snapshot));
        let n = usize::try_from(r.u64().map_err(bad)?).map_err(|_| RestoreError("count".into()))?;
        if n > r.remaining() / 8 {
            return Err(RestoreError("entry count exceeds payload".into()));
        }
        let mut map = BTreeMap::new();
        for _ in 0..n {
            map.insert(r.bytes().map_err(bad)?, r.bytes().map_err(bad)?);
        }
        r.finish().map_err(bad)?;
        self.map = map;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn set(k: &str, v: &str, cond: SetCond) -> KvCommand {
        KvCommand::Set {
            key: b(k),
            value: b(v),
            cond,
        }
    }

    #[test]
    fn set_conditions() {
        let mut s = KvStore::new();
        assert_eq!(
            s.apply_command(set("a", "1", SetCond::IfPresent)),
            KvReply::Nil
        );
        assert_eq!(
            s.apply_command(set("a", "1", SetCond::IfAbsent)),
            KvReply::Ok
        );
        assert_eq!(
            s.apply_command(set("a", "2", SetCond::IfAbsent)),
            KvReply::Nil
        );
        assert_eq!(
            s.apply_command(set("a", "3", SetCond::IfPresent)),
            KvReply::Ok
        );
        assert_eq!(s.run_query(&KvQuery::Get(b("a"))), KvReply::Bulk(b("3")));
    }

    #[test]
    fn incr_rules() {
        let mut s = KvStore::new();
        let incr = |by| KvCommand::Incr { key: b("n"), by };
        assert_eq!(s.apply_command(incr(5)), KvReply::Int(5));
        assert_eq!(s.apply_command(incr(-7)), KvReply::Int(-2));
        s.apply_command(set("n", "9223372036854775807", SetCond::Always));
        assert!(matches!(s.apply_command(incr(1)), KvReply::Error(_)));
        s.apply_command(set("n", "007", SetCond::Always));
        assert_eq!(s.apply_command(incr(1)), KvReply::Error(NOT_INTEGER.into()));
        s.apply_command(set("n", " 7", SetCond::Always));
        assert_eq!(s.apply_command(incr(1)), KvReply::Error(NOT_INTEGER.into()));
        s.apply_command(set("n", "-0", SetCond::Always));
        assert_eq!(s.apply_command(incr(1)), KvReply::Error(NOT_INTEGER.into()));
    }

    #[test]
    fn del_exists_mget_counting() {
        let mut s = KvStore::new();
        s.apply_command(KvCommand::MSet(vec![(b("a"), b("1")), (b("b"), b("2"))]));
        assert_eq!(
            s.run_query(&KvQuery::Exists(vec![b("a"), b("a"), b("z")])),
            KvReply::Int(2)
        );
        assert_eq!(
            s.run_query(&KvQuery::MGet(vec![b("a"), b("z")])),
            KvReply::Array(vec![Some(b("1")), None])
        );
        assert_eq!(
            s.apply_command(KvCommand::Del(vec![b("a"), b("a"), b("z")])),
            KvReply::Int(1)
        );
        assert_eq!(s.run_query(&KvQuery::DbSize), KvReply::Int(1));
    }

    #[test]
    fn malformed_bytes_give_an_error_reply_not_a_panic() {
        let mut s = KvStore::new();
        assert!(matches!(
            KvReply::decode(&s.apply(&[0xff, 1, 2])),
            Ok(KvReply::Error(_))
        ));
        assert!(matches!(
            KvReply::decode(&s.query(&[])),
            Ok(KvReply::Error(_))
        ));
    }

    #[test]
    fn restore_rejects_garbage() {
        let mut s = KvStore::new();
        assert!(s.restore(&[1, 2, 3]).is_err());
        assert!(s.restore(&u64::MAX.to_le_bytes()).is_err());
    }

    fn arb_cmd() -> impl Strategy<Value = KvCommand> {
        let k = proptest::collection::vec(any::<u8>(), 0..8).prop_map(Bytes::from);
        let v = proptest::collection::vec(any::<u8>(), 0..16).prop_map(Bytes::from);
        prop_oneof![
            (k.clone(), v.clone(), 0u8..3).prop_map(|(key, value, c)| KvCommand::Set {
                key,
                value,
                cond: [SetCond::Always, SetCond::IfAbsent, SetCond::IfPresent][c as usize]
            }),
            proptest::collection::vec(k.clone(), 0..4).prop_map(KvCommand::Del),
            (k.clone(), any::<i64>()).prop_map(|(key, by)| KvCommand::Incr { key, by }),
            proptest::collection::vec((k, v), 0..4).prop_map(KvCommand::MSet),
        ]
    }

    proptest! {
        #[test]
        fn command_roundtrip(c in arb_cmd()) {
            prop_assert_eq!(KvCommand::decode(c.encode()), Ok(c));
        }

        #[test]
        fn decoders_never_panic(data in proptest::collection::vec(any::<u8>(), 0..128)) {
            let _ = KvCommand::decode(Bytes::from(data.clone()));
            let _ = KvQuery::decode(Bytes::from(data.clone()));
            let _ = KvReply::decode(&data);
            let _ = KvStore::new().restore(&data);
        }

        #[test]
        fn snapshot_restores_identical_state(cmds in proptest::collection::vec(arb_cmd(), 0..40)) {
            let mut a = KvStore::new();
            for c in cmds { a.apply_command(c); }
            let mut b = KvStore::new();
            b.restore(&a.snapshot()).unwrap();
            prop_assert_eq!(&a, &b);
            prop_assert_eq!(a.snapshot(), b.snapshot());
        }

        #[test]
        fn incr_matches_i128_arithmetic(start in any::<i64>(), by in any::<i64>()) {
            let mut s = KvStore::new();
            s.apply_command(set("n", &start.to_string(), SetCond::Always));
            let r = s.apply_command(KvCommand::Incr { key: b("n"), by });
            let wide = i128::from(start) + i128::from(by);
            match i64::try_from(wide) {
                Ok(n) => prop_assert_eq!(r, KvReply::Int(n)),
                Err(_) => prop_assert!(matches!(r, KvReply::Error(_))),
            }
        }
    }
}
