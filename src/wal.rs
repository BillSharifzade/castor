//! The on-disk log: a checksummed write-ahead log plus a snapshot file.
//!
//! Record layout: `len:u32le | crc32c:u32le | kind:u8 | payload`, where `len` counts the
//! kind byte and payload, and the checksum covers `len`, `kind` and the payload. Records
//! are only ever appended. Truncating a conflicting suffix is itself a record, so a torn
//! write can only ever lose a suffix of what was written since the last sync.
//!
//! Each flush starts with a *durable* record: the length of the file that was already
//! synced when the flush began. Recovery reads records until the first one that is short,
//! fails its checksum or does not parse. If that point lies below an offset which any later
//! intact durable record (or the end of the file) shows to have been synced, the damage is in
//! data that was acknowledged, not in an unsynced tail, and recovery refuses to continue.
//! Otherwise the file is cut there and synced. Compaction writes the snapshot file, then
//! replaces the log atomically with one holding only what follows the snapshot.

use std::io;

use bytes::{BufMut, Bytes, BytesMut};

use crate::codec::{DecodeError, Reader, put_bytes};
use crate::fs::Fs;
use crate::raft::{Entry, HardState, Index, Snapshot, Term};

pub(crate) const WAL: &str = "wal";
pub(crate) const SNAP: &str = "snapshot";

const K_HARD_STATE: u8 = 1;
const K_ENTRY: u8 = 2;
const K_TRUNCATE: u8 = 3;
const K_DURABLE: u8 = 4;

/// Largest record the reader accepts; guards against a garbage length field.
pub const MAX_RECORD: u32 = 128 * 1024 * 1024;

/// What was found on disk.
#[derive(Debug, Default)]
pub struct Recovered {
    /// Term and vote.
    pub hard_state: HardState,
    /// Latest snapshot, if any.
    pub snapshot: Option<Snapshot>,
    /// Log entries following the snapshot.
    pub entries: Vec<Entry>,
    /// Bytes cut from the end of the log because they were incomplete or failed their checksum.
    pub discarded_bytes: u64,
}

/// The write-ahead log over some [`Fs`].
#[derive(Debug)]
pub struct Wal<F: Fs> {
    fs: F,
    buf: Vec<u8>,
    unsynced: bool,
    /// Bytes in the log file, whether synced or not.
    file_len: u64,
    /// Bytes of the log file known to be on disk.
    synced_len: u64,
}

fn corrupt(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn put_record(out: &mut Vec<u8>, kind: u8, payload: &[u8]) {
    let len = u32::try_from(payload.len() + 1).unwrap_or(u32::MAX);
    let mut body = Vec::with_capacity(payload.len() + 1);
    body.push(kind);
    body.extend_from_slice(payload);
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), &body);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&body);
}

fn encode_hard_state(hs: HardState) -> Vec<u8> {
    let mut p = Vec::with_capacity(16);
    p.extend_from_slice(&hs.term.to_le_bytes());
    p.extend_from_slice(&hs.vote.unwrap_or(0).to_le_bytes());
    p
}

fn encode_entry(e: &Entry) -> Vec<u8> {
    let mut p = BytesMut::with_capacity(e.data.len() + 24);
    p.put_u64_le(e.term);
    p.put_u64_le(e.index);
    put_bytes(&mut p, &e.data);
    p.to_vec()
}

/// Serialise a snapshot file.
pub fn encode_snapshot(s: &Snapshot) -> Vec<u8> {
    let mut body = Vec::with_capacity(s.data.len() + 24);
    body.extend_from_slice(&s.index.to_le_bytes());
    body.extend_from_slice(&s.term.to_le_bytes());
    body.extend_from_slice(&(s.data.len() as u64).to_le_bytes());
    body.extend_from_slice(&s.data);
    let mut out = Vec::with_capacity(body.len() + 4);
    out.extend_from_slice(&crc32c::crc32c(&body).to_le_bytes());
    out.extend_from_slice(&body);
    out
}

/// Parse a snapshot file.
pub fn decode_snapshot(raw: Vec<u8>) -> Result<Snapshot, DecodeError> {
    let raw = Bytes::from(raw);
    let mut r = Reader::new(raw.clone());
    let crc = r.u32()?;
    if crc32c::crc32c(raw.get(4..).unwrap_or_default()) != crc {
        return Err(DecodeError("snapshot checksum mismatch"));
    }
    let index = r.u64()?;
    let term = r.u64()?;
    let len = usize::try_from(r.u64()?).map_err(|_| DecodeError("snapshot too large"))?;
    let data = r.take(len)?;
    r.finish()?;
    Ok(Snapshot { index, term, data })
}

enum Record {
    HardState(HardState),
    Entry(Entry),
    Truncate(Index),
    Durable(u64),
}

fn decode_record(kind: u8, payload: Bytes) -> Result<Record, DecodeError> {
    let mut r = Reader::new(payload);
    let rec = match kind {
        K_HARD_STATE => {
            let term = r.u64()?;
            let vote = r.u64()?;
            Record::HardState(HardState {
                term,
                vote: (vote != 0).then_some(vote),
            })
        }
        K_ENTRY => Record::Entry(Entry {
            term: r.u64()?,
            index: r.u64()?,
            data: r.bytes()?,
        }),
        K_TRUNCATE => Record::Truncate(r.u64()?),
        K_DURABLE => Record::Durable(r.u64()?),
        _ => return Err(DecodeError("unknown record kind")),
    };
    r.finish()?;
    Ok(rec)
}

/// The largest offset declared durable by an intact durable record that starts after `from`.
fn declared_durable_after(raw: &[u8], from: usize) -> u64 {
    let mut best = 0;
    let mut q = from + 1;
    while let Some(head) = raw.get(q..q + 17) {
        if head.first() == Some(&9)
            && head.get(1..4) == Some(&[0, 0, 0])
            && head.get(8) == Some(&K_DURABLE)
        {
            let mut c = [0u8; 4];
            c.copy_from_slice(head.get(4..8).unwrap_or_default());
            let crc = u32::from_le_bytes(c);
            let body = head.get(8..17).unwrap_or_default();
            if crc32c::crc32c_append(crc32c::crc32c(&9u32.to_le_bytes()), body) == crc {
                let mut d = [0u8; 8];
                d.copy_from_slice(body.get(1..9).unwrap_or_default());
                best = best.max(u64::from_le_bytes(d));
            }
        }
        q += 1;
    }
    best
}

impl<F: Fs> Wal<F> {
    /// Recover whatever is on disk, make it durable, and prepare for appending after it.
    ///
    /// Fails if damage is found in bytes that had already been synced.
    pub fn open(fs: F) -> io::Result<(Wal<F>, Recovered)> {
        Wal::open_with(fs, true)
    }

    /// [`Wal::open`], optionally without syncing what was recovered (the `SkipRecoverySync` defect).
    pub(crate) fn open_with(mut fs: F, sync_recovered: bool) -> io::Result<(Wal<F>, Recovered)> {
        let snapshot = match fs.read(SNAP)? {
            Some(raw) => Some(decode_snapshot(raw).map_err(|e| corrupt(e.0))?),
            None => None,
        };
        let snap_index = snapshot.as_ref().map_or(0, |s| s.index);
        let raw = fs.read(WAL)?.unwrap_or_default();
        let raw = Bytes::from(raw);
        let mut rec = Recovered {
            snapshot,
            ..Recovered::default()
        };
        let mut pos = 0usize;
        let mut declared = 0u64;
        // Term the old log gave to the entry at the snapshot index, to spot a stale conflicting suffix.
        let mut term_at_snapshot: Option<Term> = None;
        while let Some(header) = raw.get(pos..pos + 8) {
            let mut a = [0u8; 4];
            a.copy_from_slice(header.get(..4).unwrap_or_default());
            let len = u32::from_le_bytes(a);
            a.copy_from_slice(header.get(4..8).unwrap_or_default());
            let crc = u32::from_le_bytes(a);
            if len == 0 || len > MAX_RECORD {
                break;
            }
            let end = pos + 8 + len as usize;
            let Some(body) = raw.get(pos + 8..end) else {
                break;
            };
            if crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), body) != crc {
                break;
            }
            let Some((&kind, _)) = body.split_first() else {
                break;
            };
            let Ok(record) = decode_record(kind, raw.slice(pos + 9..end)) else {
                break;
            };
            match record {
                Record::HardState(hs) => rec.hard_state = hs,
                Record::Durable(d) => declared = declared.max(d),
                Record::Entry(e) => {
                    if e.index == snap_index {
                        term_at_snapshot = Some(e.term);
                    }
                    if e.index > snap_index {
                        let expect = snap_index + rec.entries.len() as u64 + 1;
                        if e.index != expect {
                            return Err(corrupt("gap in write-ahead log"));
                        }
                        rec.entries.push(e);
                    }
                }
                Record::Truncate(from) => {
                    if from <= snap_index {
                        term_at_snapshot = None;
                    }
                    let keep = from.saturating_sub(snap_index + 1);
                    rec.entries
                        .truncate(usize::try_from(keep).unwrap_or(usize::MAX));
                }
            }
            pos = end;
        }
        if pos < raw.len() {
            declared = declared.max(declared_durable_after(&raw, pos));
        }
        if (pos as u64) < declared {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "file `{WAL}` is damaged at offset {pos}, but its first {declared} bytes had \
                     already been synced: this is corruption of acknowledged data, not a torn \
                     write. This node cannot be recovered from this directory; rebuild it from \
                     its peers instead of starting it"
                ),
            ));
        }
        let mut file_len = pos as u64;
        let stale_suffix =
            term_at_snapshot.is_some_and(|t| rec.snapshot.as_ref().is_some_and(|s| s.term != t));
        if stale_suffix {
            // A snapshot install was interrupted after the snapshot was written but before the log
            // was replaced, and the old log disagrees with the snapshot: none of it may be kept.
            rec.entries.clear();
            rec.discarded_bytes = raw.len() as u64;
            let mut fresh = Vec::new();
            put_record(&mut fresh, K_HARD_STATE, &encode_hard_state(rec.hard_state));
            fs.write_atomic(WAL, &fresh)?;
            file_len = fresh.len() as u64;
        } else {
            if pos < raw.len() {
                rec.discarded_bytes = (raw.len() - pos) as u64;
                fs.truncate(WAL, pos as u64)?;
            }
            if sync_recovered && !raw.is_empty() {
                fs.sync(WAL)?;
            }
        }
        Ok((
            Wal {
                fs,
                buf: Vec::new(),
                unsynced: false,
                file_len,
                synced_len: if sync_recovered || stale_suffix {
                    file_len
                } else {
                    0
                },
            },
            rec,
        ))
    }

    /// Queue a term/vote record.
    pub fn put_hard_state(&mut self, hs: HardState) {
        put_record(&mut self.buf, K_HARD_STATE, &encode_hard_state(hs));
    }

    /// Queue entries.
    pub fn put_entries(&mut self, entries: &[Entry]) {
        for e in entries {
            put_record(&mut self.buf, K_ENTRY, &encode_entry(e));
        }
    }

    /// Queue a truncation of every entry with index `>= from`.
    pub fn put_truncate(&mut self, from: Index) {
        put_record(&mut self.buf, K_TRUNCATE, &from.to_le_bytes());
    }

    /// Whether anything is queued or written but not yet durable.
    pub fn is_dirty(&self) -> bool {
        !self.buf.is_empty() || self.unsynced
    }

    /// Write queued records in one call and fsync. Returns whether any bytes needed syncing.
    pub fn sync(&mut self) -> io::Result<bool> {
        self.write_queued()?;
        if self.unsynced {
            self.fs.sync(WAL)?;
            self.unsynced = false;
            self.synced_len = self.file_len;
            return Ok(true);
        }
        Ok(false)
    }

    /// Write queued records but do not fsync. Only used by the `AckBeforeFsync` defect.
    #[cfg(feature = "bugs")]
    pub fn write_without_sync(&mut self) -> io::Result<()> {
        self.write_queued()
    }

    /// Append everything queued, behind a record stating how much of the file is already synced.
    fn write_queued(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let mut batch = Vec::with_capacity(self.buf.len() + 17);
        put_record(&mut batch, K_DURABLE, &self.synced_len.to_le_bytes());
        batch.extend_from_slice(&self.buf);
        self.fs.append(WAL, &batch)?;
        self.file_len += batch.len() as u64;
        self.buf.clear();
        self.unsynced = true;
        Ok(())
    }

    /// Persist `snapshot` and replace the log with `hs` plus `entries`, which must follow the snapshot.
    pub fn compact(
        &mut self,
        snapshot: &Snapshot,
        hs: HardState,
        entries: &[Entry],
    ) -> io::Result<()> {
        self.fs.write_atomic(SNAP, &encode_snapshot(snapshot))?;
        let mut fresh = Vec::new();
        put_record(&mut fresh, K_HARD_STATE, &encode_hard_state(hs));
        for e in entries {
            put_record(&mut fresh, K_ENTRY, &encode_entry(e));
        }
        self.fs.write_atomic(WAL, &fresh)?;
        self.buf.clear();
        self.unsynced = false;
        self.file_len = fresh.len() as u64;
        self.synced_len = self.file_len;
        Ok(())
    }

    /// Give back the file system (used by tests).
    pub fn into_fs(self) -> F {
        self.fs
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[derive(Default)]
    struct Mem(HashMap<String, Vec<u8>>, Vec<String>);

    impl Fs for Mem {
        fn read(&mut self, name: &str) -> io::Result<Option<Vec<u8>>> {
            Ok(self.0.get(name).cloned())
        }
        fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
            self.0
                .entry(name.to_owned())
                .or_default()
                .extend_from_slice(data);
            Ok(())
        }
        fn sync(&mut self, name: &str) -> io::Result<()> {
            self.1.push(name.to_owned());
            Ok(())
        }
        fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
            if let Some(v) = self.0.get_mut(name) {
                v.truncate(len as usize);
            }
            Ok(())
        }
        fn write_atomic(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
            self.0.insert(name.to_owned(), data.to_vec());
            Ok(())
        }
    }

    fn entry(term: u64, index: u64, d: &str) -> Entry {
        Entry {
            term,
            index,
            data: Bytes::copy_from_slice(d.as_bytes()),
        }
    }

    #[test]
    fn roundtrip_with_truncate() {
        let (mut w, rec) = Wal::open(Mem::default()).unwrap();
        assert!(rec.entries.is_empty());
        w.put_hard_state(HardState {
            term: 2,
            vote: Some(3),
        });
        w.put_entries(&[entry(1, 1, "a"), entry(1, 2, "b"), entry(1, 3, "c")]);
        w.put_truncate(2);
        w.put_entries(&[entry(2, 2, "x")]);
        assert!(w.sync().unwrap());
        assert!(!w.sync().unwrap());
        let (_, rec) = Wal::open(w.into_fs()).unwrap();
        assert_eq!(
            rec.hard_state,
            HardState {
                term: 2,
                vote: Some(3)
            }
        );
        assert_eq!(rec.entries, vec![entry(1, 1, "a"), entry(2, 2, "x")]);
        assert_eq!(rec.discarded_bytes, 0);
    }

    #[test]
    fn every_torn_prefix_recovers_a_prefix_of_the_records() {
        let (mut w, _) = Wal::open(Mem::default()).unwrap();
        w.put_hard_state(HardState {
            term: 1,
            vote: Some(1),
        });
        w.put_entries(&[
            entry(1, 1, "alpha"),
            entry(1, 2, "beta"),
            entry(1, 3, "gamma"),
        ]);
        w.sync().unwrap();
        let full = w.into_fs().0.remove(WAL).unwrap();
        let mut last = 0;
        for cut in 0..=full.len() {
            let mut m = Mem::default();
            m.0.insert(WAL.into(), full[..cut].to_vec());
            let (_, rec) = Wal::open(m).unwrap();
            assert!(
                rec.entries.len() >= last,
                "recovery must be monotone in the prefix"
            );
            last = rec.entries.len();
            assert!(rec.discarded_bytes as usize <= cut);
        }
        assert_eq!(last, 3);
    }

    /// Records of `n` flushes, each synced on its own, and the file offset at which each flush starts.
    fn multi_flush_log(flushes: u64) -> (Vec<u8>, Vec<usize>) {
        let (mut w, _) = Wal::open(Mem::default()).unwrap();
        let mut starts = Vec::new();
        let mut at = 0;
        for i in 1..=flushes {
            starts.push(at);
            if i == 1 {
                w.put_hard_state(HardState {
                    term: 1,
                    vote: Some(2),
                });
            }
            w.put_entries(&[entry(1, 2 * i - 1, "left"), entry(1, 2 * i, "right")]);
            w.sync().unwrap();
            at = w.file_len as usize;
        }
        (w.into_fs().0.remove(WAL).unwrap(), starts)
    }

    fn open_raw(raw: Vec<u8>) -> io::Result<(Wal<Mem>, Recovered)> {
        let mut m = Mem::default();
        m.0.insert(WAL.into(), raw);
        Wal::open(m)
    }

    #[test]
    fn damage_in_the_last_flush_is_a_torn_tail_and_is_cut() {
        let (mut raw, _) = multi_flush_log(1);
        let len = raw.len();
        raw[len - 3] ^= 0x40;
        let (_, rec) = open_raw(raw).unwrap();
        assert_eq!(rec.entries.len(), 1);
        assert!(rec.discarded_bytes > 0);
    }

    #[test]
    fn a_flipped_bit_anywhere_is_refused_or_lies_in_the_last_flush() {
        let (raw, starts) = multi_flush_log(5);
        let last_flush = starts.last().copied().unwrap();
        let mut refused = 0;
        let mut cut = 0;
        for at in 0..raw.len() {
            for flip in [0x01u8, 0x80] {
                let mut damaged = raw.clone();
                damaged[at] ^= flip;
                match open_raw(damaged) {
                    Err(e) => {
                        let msg = e.to_string();
                        assert!(
                            msg.contains("offset")
                                && msg.contains("`wal`")
                                && msg.contains("peers"),
                            "unhelpful message: {msg}"
                        );
                        refused += 1;
                    }
                    Ok((_, rec)) => {
                        assert!(
                            at >= last_flush,
                            "a flip at byte {at}, before the last flush at {last_flush}, was silently cut"
                        );
                        assert!(rec.entries.len() >= 8, "only the last flush may be lost");
                        cut += 1;
                    }
                }
            }
        }
        assert!(refused > 0 && cut > 0);
    }

    #[test]
    fn a_log_that_ends_before_its_durable_prefix_is_refused() {
        let (raw, starts) = multi_flush_log(4);
        let third = starts[2];
        // Lose everything from the middle of the third flush on, but keep the fourth flush's header.
        let mut damaged = raw[..third + 2].to_vec();
        damaged.extend_from_slice(&raw[starts[3]..]);
        assert!(open_raw(damaged).is_err());
        // A plain truncation is only a shorter log.
        assert!(open_raw(raw[..third + 2].to_vec()).is_ok());
    }

    #[test]
    fn every_prefix_of_a_multi_flush_log_recovers() {
        let (raw, _) = multi_flush_log(4);
        let mut last = 0;
        for cut in 0..=raw.len() {
            let (_, rec) = open_raw(raw[..cut].to_vec()).unwrap();
            assert!(rec.entries.len() >= last);
            last = rec.entries.len();
        }
        assert_eq!(last, 8);
    }

    #[test]
    fn recovery_syncs_what_it_read_even_when_nothing_was_cut() {
        let (raw, _) = multi_flush_log(2);
        let mut m = Mem::default();
        m.0.insert(WAL.into(), raw);
        let (w, _) = Wal::open(m).unwrap();
        assert_eq!(w.into_fs().1, vec![WAL.to_owned()]);
        let (w, _) = Wal::open(Mem::default()).unwrap();
        assert!(
            w.into_fs().1.is_empty(),
            "an empty directory has nothing to sync"
        );
    }

    #[test]
    fn appending_after_recovery_keeps_the_log_valid() {
        let (raw, _) = multi_flush_log(3);
        let (mut w, rec) = open_raw(raw).unwrap();
        assert_eq!(rec.entries.len(), 6);
        w.put_entries(&[entry(1, 7, "more")]);
        w.sync().unwrap();
        let (_, rec) = Wal::open(w.into_fs()).unwrap();
        assert_eq!(rec.entries.len(), 7);
        assert_eq!(rec.discarded_bytes, 0);
    }

    #[test]
    fn a_stale_suffix_behind_a_conflicting_snapshot_is_dropped() {
        // The old log says index 2 was term 1 and holds a suffix; the snapshot says index 2 was term 2.
        let (mut w, _) = Wal::open(Mem::default()).unwrap();
        w.put_hard_state(HardState {
            term: 3,
            vote: Some(1),
        });
        w.put_entries(&[entry(1, 1, "a"), entry(1, 2, "b"), entry(1, 3, "stale")]);
        w.sync().unwrap();
        let mut fs = w.into_fs();
        let snap = Snapshot {
            index: 2,
            term: 2,
            data: Bytes::from_static(b"state"),
        };
        fs.write_atomic(SNAP, &encode_snapshot(&snap)).unwrap();
        let (mut w, rec) = Wal::open(fs).unwrap();
        assert!(rec.entries.is_empty(), "the stale entry 3 must not survive");
        assert_eq!(rec.hard_state.term, 3);
        // The log on disk was replaced, so entries appended now survive another restart.
        w.put_entries(&[entry(3, 3, "fresh")]);
        w.sync().unwrap();
        let (_, rec) = Wal::open(w.into_fs()).unwrap();
        assert_eq!(rec.entries, vec![entry(3, 3, "fresh")]);
    }

    #[test]
    fn zeroed_block_is_not_a_record() {
        let mut m = Mem::default();
        m.0.insert(WAL.into(), vec![0u8; 512]);
        let (_, rec) = Wal::open(m).unwrap();
        assert!(rec.entries.is_empty());
        assert_eq!(rec.discarded_bytes, 512);
    }

    #[test]
    fn snapshot_roundtrip_and_compaction() {
        let (mut w, _) = Wal::open(Mem::default()).unwrap();
        w.put_entries(&[entry(1, 1, "a"), entry(1, 2, "b"), entry(1, 3, "c")]);
        w.sync().unwrap();
        let snap = Snapshot {
            index: 2,
            term: 1,
            data: Bytes::from_static(b"state"),
        };
        w.compact(
            &snap,
            HardState {
                term: 1,
                vote: None,
            },
            &[entry(1, 3, "c")],
        )
        .unwrap();
        let (_, rec) = Wal::open(w.into_fs()).unwrap();
        assert_eq!(rec.snapshot, Some(snap));
        assert_eq!(rec.entries, vec![entry(1, 3, "c")]);
    }

    #[test]
    fn crash_between_snapshot_and_log_rewrite_is_harmless() {
        let (mut w, _) = Wal::open(Mem::default()).unwrap();
        w.put_entries(&[entry(1, 1, "a"), entry(1, 2, "b"), entry(1, 3, "c")]);
        w.sync().unwrap();
        let mut fs = w.into_fs();
        let snap = Snapshot {
            index: 2,
            term: 1,
            data: Bytes::from_static(b"state"),
        };
        fs.write_atomic(SNAP, &encode_snapshot(&snap)).unwrap();
        let (_, rec) = Wal::open(fs).unwrap();
        assert_eq!(rec.entries, vec![entry(1, 3, "c")]);
    }

    #[test]
    fn corrupt_snapshot_refuses_to_start() {
        let mut m = Mem::default();
        let mut raw = encode_snapshot(&Snapshot {
            index: 1,
            term: 1,
            data: Bytes::from_static(b"x"),
        });
        raw[10] ^= 1;
        m.0.insert(SNAP.into(), raw);
        assert!(Wal::open(m).is_err());
    }
}
