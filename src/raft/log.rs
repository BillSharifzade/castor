//! The in-memory part of the log: everything after the last snapshot.

use std::collections::VecDeque;

use super::types::{Entry, Index, Term};

#[derive(Clone, Debug)]
pub(crate) struct RaftLog {
    snap_index: Index,
    snap_term: Term,
    entries: VecDeque<Entry>,
}

impl RaftLog {
    pub(crate) fn new(snap_index: Index, snap_term: Term, entries: Vec<Entry>) -> RaftLog {
        RaftLog {
            snap_index,
            snap_term,
            entries: entries.into(),
        }
    }

    pub(crate) fn snap_index(&self) -> Index {
        self.snap_index
    }

    pub(crate) fn snap_term(&self) -> Term {
        self.snap_term
    }

    pub(crate) fn last_index(&self) -> Index {
        self.snap_index + self.entries.len() as u64
    }

    pub(crate) fn last_term(&self) -> Term {
        self.entries.back().map_or(self.snap_term, |e| e.term)
    }

    pub(crate) fn term_at(&self, index: Index) -> Option<Term> {
        if index == self.snap_index {
            return Some(self.snap_term);
        }
        let offset = index.checked_sub(self.snap_index + 1)?;
        self.entries
            .get(usize::try_from(offset).ok()?)
            .map(|e| e.term)
    }

    /// Entries from `from` (inclusive), at most `max_bytes` of payload but always at least one if any exist.
    pub(crate) fn slice(&self, from: Index, max_bytes: usize) -> Vec<Entry> {
        let Some(offset) = from.checked_sub(self.snap_index + 1) else {
            return Vec::new();
        };
        let Ok(offset) = usize::try_from(offset) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let mut bytes = 0usize;
        for e in self.entries.iter().skip(offset) {
            bytes += e.data.len() + 24;
            if !out.is_empty() && bytes > max_bytes {
                break;
            }
            out.push(e.clone());
        }
        out
    }

    /// Entries in `(after, upto]`.
    pub(crate) fn range(&self, after: Index, upto: Index) -> Vec<Entry> {
        let Some(offset) = after.checked_sub(self.snap_index) else {
            return Vec::new();
        };
        let want = upto.saturating_sub(after);
        self.entries
            .iter()
            .skip(usize::try_from(offset).unwrap_or(usize::MAX))
            .take(usize::try_from(want).unwrap_or(usize::MAX))
            .cloned()
            .collect()
    }

    pub(crate) fn all(&self) -> Vec<Entry> {
        self.entries.iter().cloned().collect()
    }

    pub(crate) fn append(&mut self, entries: &[Entry]) {
        self.entries.extend(entries.iter().cloned());
    }

    pub(crate) fn truncate_from(&mut self, index: Index) {
        if let Some(offset) = index.checked_sub(self.snap_index + 1) {
            self.entries
                .truncate(usize::try_from(offset).unwrap_or(usize::MAX));
        }
    }

    pub(crate) fn compact_to(&mut self, index: Index, term: Term) {
        let drop = index.saturating_sub(self.snap_index);
        let drop = usize::try_from(drop)
            .unwrap_or(usize::MAX)
            .min(self.entries.len());
        self.entries.drain(..drop);
        self.snap_index = index;
        self.snap_term = term;
    }

    pub(crate) fn reset_to_snapshot(&mut self, index: Index, term: Term) {
        self.entries.clear();
        self.snap_index = index;
        self.snap_term = term;
    }
}
