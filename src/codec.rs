//! Binary encoding of peer messages.
//!
//! Fixed-width little-endian integers, length-prefixed byte strings. Decoding
//! validates every length against the bytes that remain before allocating, rejects
//! trailing bytes and unknown tags, and never panics.

use bytes::{BufMut, Bytes, BytesMut};

use crate::raft::{Body, Entry, Message, Snapshot};

/// Why a buffer is not a valid message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodeError(pub &'static str);

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "decode error: {}", self.0)
    }
}

impl std::error::Error for DecodeError {}

const T_PREVOTE: u8 = 1;
const T_PREVOTE_RESP: u8 = 2;
const T_VOTE: u8 = 3;
const T_VOTE_RESP: u8 = 4;
const T_APPEND: u8 = 5;
const T_APPEND_RESP: u8 = 6;
const T_SNAPSHOT: u8 = 7;

/// Smallest encoded entry: term, index and an empty payload.
const ENTRY_MIN: usize = 8 + 8 + 4;

/// Cursor over a [`Bytes`] buffer.
#[derive(Debug)]
pub(crate) struct Reader {
    buf: Bytes,
    pos: usize,
}

impl Reader {
    pub(crate) fn new(buf: Bytes) -> Reader {
        Reader { buf, pos: 0 }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    pub(crate) fn u8(&mut self) -> Result<u8, DecodeError> {
        let b = *self.buf.get(self.pos).ok_or(DecodeError("truncated"))?;
        self.pos += 1;
        Ok(b)
    }

    pub(crate) fn u32(&mut self) -> Result<u32, DecodeError> {
        let s = self.take(4)?;
        let mut a = [0u8; 4];
        a.copy_from_slice(&s);
        Ok(u32::from_le_bytes(a))
    }

    pub(crate) fn u64(&mut self) -> Result<u64, DecodeError> {
        let s = self.take(8)?;
        let mut a = [0u8; 8];
        a.copy_from_slice(&s);
        Ok(u64::from_le_bytes(a))
    }

    pub(crate) fn i64(&mut self) -> Result<i64, DecodeError> {
        Ok(self.u64()? as i64)
    }

    pub(crate) fn bool(&mut self) -> Result<bool, DecodeError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(DecodeError("bad bool")),
        }
    }

    pub(crate) fn take(&mut self, n: usize) -> Result<Bytes, DecodeError> {
        if n > self.remaining() {
            return Err(DecodeError("truncated"));
        }
        let out = self.buf.slice(self.pos..self.pos + n);
        self.pos += n;
        Ok(out)
    }

    pub(crate) fn bytes(&mut self) -> Result<Bytes, DecodeError> {
        let n = self.u32()? as usize;
        self.take(n)
    }

    pub(crate) fn finish(self) -> Result<(), DecodeError> {
        if self.remaining() == 0 {
            Ok(())
        } else {
            Err(DecodeError("trailing bytes"))
        }
    }
}

pub(crate) fn put_bytes(out: &mut BytesMut, b: &[u8]) {
    out.put_u32_le(u32::try_from(b.len()).unwrap_or(u32::MAX));
    out.put_slice(b);
}

fn put_entry(out: &mut BytesMut, e: &Entry) {
    out.put_u64_le(e.term);
    out.put_u64_le(e.index);
    put_bytes(out, &e.data);
}

fn get_entry(r: &mut Reader) -> Result<Entry, DecodeError> {
    Ok(Entry {
        term: r.u64()?,
        index: r.u64()?,
        data: r.bytes()?,
    })
}

/// Serialise one message.
pub fn encode_message(m: &Message) -> Bytes {
    let mut out = BytesMut::with_capacity(64);
    out.put_u64_le(m.from);
    out.put_u64_le(m.to);
    out.put_u64_le(m.term);
    match &m.body {
        Body::PreVote {
            last_index,
            last_term,
        } => {
            out.put_u8(T_PREVOTE);
            out.put_u64_le(*last_index);
            out.put_u64_le(*last_term);
        }
        Body::PreVoteResp { granted } => {
            out.put_u8(T_PREVOTE_RESP);
            out.put_u8(u8::from(*granted));
        }
        Body::Vote {
            last_index,
            last_term,
        } => {
            out.put_u8(T_VOTE);
            out.put_u64_le(*last_index);
            out.put_u64_le(*last_term);
        }
        Body::VoteResp { granted } => {
            out.put_u8(T_VOTE_RESP);
            out.put_u8(u8::from(*granted));
        }
        Body::Append {
            prev_index,
            prev_term,
            commit,
            entries,
            seq,
        } => {
            out.put_u8(T_APPEND);
            out.put_u64_le(*prev_index);
            out.put_u64_le(*prev_term);
            out.put_u64_le(*commit);
            out.put_u64_le(*seq);
            out.put_u32_le(u32::try_from(entries.len()).unwrap_or(u32::MAX));
            for e in entries {
                put_entry(&mut out, e);
            }
        }
        Body::AppendResp {
            success,
            match_index,
            hint,
            seq,
        } => {
            out.put_u8(T_APPEND_RESP);
            out.put_u8(u8::from(*success));
            out.put_u64_le(*match_index);
            out.put_u64_le(*hint);
            out.put_u64_le(*seq);
        }
        Body::Snapshot { snapshot, seq } => {
            out.put_u8(T_SNAPSHOT);
            out.put_u64_le(*seq);
            out.put_u64_le(snapshot.index);
            out.put_u64_le(snapshot.term);
            put_bytes(&mut out, &snapshot.data);
        }
    }
    out.freeze()
}

/// Parse one message from exactly `buf`.
pub fn decode_message(buf: Bytes) -> Result<Message, DecodeError> {
    let mut r = Reader::new(buf);
    let from = r.u64()?;
    let to = r.u64()?;
    let term = r.u64()?;
    let body = match r.u8()? {
        T_PREVOTE => Body::PreVote {
            last_index: r.u64()?,
            last_term: r.u64()?,
        },
        T_PREVOTE_RESP => Body::PreVoteResp { granted: r.bool()? },
        T_VOTE => Body::Vote {
            last_index: r.u64()?,
            last_term: r.u64()?,
        },
        T_VOTE_RESP => Body::VoteResp { granted: r.bool()? },
        T_APPEND => {
            let prev_index = r.u64()?;
            let prev_term = r.u64()?;
            let commit = r.u64()?;
            let seq = r.u64()?;
            let count = r.u32()? as usize;
            if count > r.remaining() / ENTRY_MIN {
                return Err(DecodeError("entry count exceeds payload"));
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                entries.push(get_entry(&mut r)?);
            }
            Body::Append {
                prev_index,
                prev_term,
                commit,
                entries,
                seq,
            }
        }
        T_APPEND_RESP => Body::AppendResp {
            success: r.bool()?,
            match_index: r.u64()?,
            hint: r.u64()?,
            seq: r.u64()?,
        },
        T_SNAPSHOT => {
            let seq = r.u64()?;
            let index = r.u64()?;
            let term = r.u64()?;
            let data = r.bytes()?;
            Body::Snapshot {
                snapshot: Snapshot { index, term, data },
                seq,
            }
        }
        _ => return Err(DecodeError("unknown message tag")),
    };
    r.finish()?;
    Ok(Message {
        from,
        to,
        term,
        body,
    })
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn arb_entry() -> impl Strategy<Value = Entry> {
        (
            any::<u64>(),
            any::<u64>(),
            proptest::collection::vec(any::<u8>(), 0..64),
        )
            .prop_map(|(term, index, d)| Entry {
                term,
                index,
                data: Bytes::from(d),
            })
    }

    fn arb_body() -> impl Strategy<Value = Body> {
        prop_oneof![
            (any::<u64>(), any::<u64>()).prop_map(|(last_index, last_term)| Body::PreVote {
                last_index,
                last_term
            }),
            any::<bool>().prop_map(|granted| Body::PreVoteResp { granted }),
            (any::<u64>(), any::<u64>()).prop_map(|(last_index, last_term)| Body::Vote {
                last_index,
                last_term
            }),
            any::<bool>().prop_map(|granted| Body::VoteResp { granted }),
            (
                any::<u64>(),
                any::<u64>(),
                any::<u64>(),
                proptest::collection::vec(arb_entry(), 0..8),
                any::<u64>()
            )
                .prop_map(|(prev_index, prev_term, commit, entries, seq)| {
                    Body::Append {
                        prev_index,
                        prev_term,
                        commit,
                        entries,
                        seq,
                    }
                }),
            (any::<bool>(), any::<u64>(), any::<u64>(), any::<u64>()).prop_map(
                |(success, match_index, hint, seq)| {
                    Body::AppendResp {
                        success,
                        match_index,
                        hint,
                        seq,
                    }
                }
            ),
            (
                any::<u64>(),
                any::<u64>(),
                proptest::collection::vec(any::<u8>(), 0..64),
                any::<u64>()
            )
                .prop_map(|(index, term, d, seq)| Body::Snapshot {
                    snapshot: Snapshot {
                        index,
                        term,
                        data: Bytes::from(d)
                    },
                    seq
                }),
        ]
    }

    proptest! {
        #[test]
        fn roundtrip(from in any::<u64>(), to in any::<u64>(), term in any::<u64>(), body in arb_body()) {
            let m = Message { from, to, term, body };
            prop_assert_eq!(decode_message(encode_message(&m)), Ok(m));
        }

        #[test]
        fn garbage_never_panics(data in proptest::collection::vec(any::<u8>(), 0..512)) {
            let _ = decode_message(Bytes::from(data));
        }

        #[test]
        fn flipped_byte_never_panics(body in arb_body(), at in any::<usize>(), x in 1u8..) {
            let m = Message { from: 1, to: 2, term: 3, body };
            let mut v = encode_message(&m).to_vec();
            let n = v.len();
            if let Some(b) = v.get_mut(at % n) {
                *b ^= x;
            }
            let _ = decode_message(Bytes::from(v));
        }

        #[test]
        fn truncation_is_rejected(body in arb_body(), cut in any::<usize>()) {
            let m = Message { from: 1, to: 2, term: 3, body };
            let v = encode_message(&m);
            let n = cut % v.len();
            prop_assert!(decode_message(v.slice(..n)).is_err());
        }
    }

    #[test]
    fn huge_entry_count_is_rejected_without_allocating() {
        let mut out = BytesMut::new();
        out.put_u64_le(1);
        out.put_u64_le(2);
        out.put_u64_le(3);
        out.put_u8(T_APPEND);
        for _ in 0..4 {
            out.put_u64_le(0);
        }
        out.put_u32_le(u32::MAX);
        assert_eq!(
            decode_message(out.freeze()),
            Err(DecodeError("entry count exceeds payload"))
        );
    }
}
