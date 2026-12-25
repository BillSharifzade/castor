//! A simulated disk that loses unsynced bytes and tears writes when a node crashes.
//!
//! Two kinds of crash are modelled. A *power cut* keeps the synced bytes and a random part of
//! the unsynced ones. A *process kill* keeps everything that was written: the bytes sit in the
//! operating system's cache, so the restarted process reads them, but they are still not on disk
//! and a later power cut can take them.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;

use super::rng::Rng;
use crate::fs::Fs;

#[derive(Debug, Default)]
struct File {
    synced: Vec<u8>,
    unsynced: Vec<u8>,
}

#[derive(Debug)]
struct Disk {
    files: BTreeMap<String, File>,
    /// Number of further mutating calls before the simulated crash.
    armed: Option<u32>,
    /// Whether the armed crash is a process kill rather than a power cut.
    armed_kill: bool,
    /// Whether the crash that happened was a process kill.
    killed: bool,
    crashed: bool,
    rng: Rng,
    torn_writes: u64,
}

/// A handle to one node's simulated disk. Clones share the same bytes.
#[derive(Clone, Debug)]
pub struct SimFs(Rc<RefCell<Disk>>);

const BLOCK: usize = 512;

fn crashed() -> io::Error {
    io::Error::other("simulated crash")
}

impl Disk {
    /// What survives of `pending` bytes that were written but never synced.
    fn survivors(&mut self, pending: &[u8]) -> Vec<u8> {
        if pending.is_empty() {
            return Vec::new();
        }
        let len = pending.len();
        match self.rng.below(10) {
            0..=2 => Vec::new(),
            3..=5 => pending
                .get(..self.rng.below(len as u64 + 1) as usize)
                .unwrap_or_default()
                .to_vec(),
            6..=7 => {
                // Whole 512-byte blocks reach the platter independently; the missing ones read as zeros.
                let mut out = vec![0u8; len];
                let mut last = 0;
                for (i, chunk) in pending.chunks(BLOCK).enumerate() {
                    if self.rng.chance(500) {
                        let at = i * BLOCK;
                        if let Some(dst) = out.get_mut(at..at + chunk.len()) {
                            dst.copy_from_slice(chunk);
                        }
                        last = at + chunk.len();
                    }
                }
                out.truncate(last);
                out
            }
            _ => {
                // A prefix whose final bytes are garbage.
                let keep = self.rng.below(len as u64 + 1) as usize;
                let mut out = pending.get(..keep).unwrap_or_default().to_vec();
                let junk = (self.rng.below(24) as usize + 1).min(out.len());
                let n = out.len();
                for b in out.get_mut(n - junk..).unwrap_or_default() {
                    *b = self.rng.next_u64() as u8;
                }
                out
            }
        }
    }

    /// Mark the crash as happened.
    fn die(&mut self) -> io::Error {
        self.crashed = true;
        self.killed = self.armed_kill;
        crashed()
    }

    fn hit(&mut self) -> io::Result<bool> {
        if self.crashed {
            return Err(crashed());
        }
        match self.armed {
            Some(0) => Ok(true),
            Some(n) => {
                self.armed = Some(n - 1);
                Ok(false)
            }
            None => Ok(false),
        }
    }
}

impl SimFs {
    /// An empty disk.
    pub fn new(rng: Rng) -> SimFs {
        SimFs(Rc::new(RefCell::new(Disk {
            files: BTreeMap::new(),
            armed: None,
            armed_kill: false,
            killed: false,
            crashed: false,
            rng,
            torn_writes: 0,
        })))
    }

    /// Crash after `calls` more mutating calls (0 means the very next one): a power cut, or a
    /// process kill if `kill` is set.
    pub fn arm(&self, calls: u32, kill: bool) {
        let mut d = self.0.borrow_mut();
        d.armed = Some(calls);
        d.armed_kill = kill;
    }

    /// Whether a simulated power cut has happened and the node has not been restarted.
    pub fn is_crashed(&self) -> bool {
        self.0.borrow().crashed
    }

    /// Number of crashes that left a partial or damaged tail behind.
    pub fn torn_writes(&self) -> u64 {
        self.0.borrow().torn_writes
    }

    /// Whether the crash that just happened was a process kill.
    pub fn was_kill(&self) -> bool {
        self.0.borrow().killed
    }

    /// The process dies: every byte written so far stays readable but unsynced bytes stay unsynced.
    pub fn kill(&self) {
        let mut d = self.0.borrow_mut();
        d.armed = None;
        d.armed_kill = false;
        d.crashed = false;
        d.killed = false;
    }

    /// Power loss: every file keeps its synced bytes plus whatever part of the unsynced bytes reached the disk.
    ///
    /// If an armed crash fired as a process kill this behaves like [`SimFs::kill`].
    pub fn crash(&self) {
        if self.was_kill() {
            self.kill();
            return;
        }
        let mut d = self.0.borrow_mut();
        let names: Vec<String> = d.files.keys().cloned().collect();
        for name in names {
            let pending = d
                .files
                .get_mut(&name)
                .map(|f| std::mem::take(&mut f.unsynced))
                .unwrap_or_default();
            if pending.is_empty() {
                continue;
            }
            let kept = d.survivors(&pending);
            if kept != pending {
                d.torn_writes += 1;
            }
            if let Some(f) = d.files.get_mut(&name) {
                f.synced.extend_from_slice(&kept);
            }
        }
        d.armed = None;
        d.armed_kill = false;
        d.crashed = false;
    }
}

impl Fs for SimFs {
    fn read(&mut self, name: &str) -> io::Result<Option<Vec<u8>>> {
        let d = self.0.borrow();
        if d.crashed {
            return Err(crashed());
        }
        Ok(d.files.get(name).map(|f| {
            let mut v = f.synced.clone();
            v.extend_from_slice(&f.unsynced);
            v
        }))
    }

    fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        let mut d = self.0.borrow_mut();
        if d.hit()? {
            return Err(d.die());
        }
        d.files
            .entry(name.to_owned())
            .or_default()
            .unsynced
            .extend_from_slice(data);
        Ok(())
    }

    fn sync(&mut self, name: &str) -> io::Result<()> {
        let mut d = self.0.borrow_mut();
        if d.hit()? {
            if d.armed_kill {
                // The process dies before the fsync call completes; the written bytes stay in the cache.
                return Err(d.die());
            }
            // The power fails in the middle of the flush.
            let pending = d
                .files
                .get_mut(name)
                .map(|f| std::mem::take(&mut f.unsynced))
                .unwrap_or_default();
            let kept = d.survivors(&pending);
            if kept != pending {
                d.torn_writes += 1;
            }
            if let Some(f) = d.files.get_mut(name) {
                f.synced.extend_from_slice(&kept);
            }
            return Err(d.die());
        }
        if let Some(f) = d.files.get_mut(name) {
            let pending = std::mem::take(&mut f.unsynced);
            f.synced.extend_from_slice(&pending);
        }
        Ok(())
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        let mut d = self.0.borrow_mut();
        if d.hit()? {
            return Err(d.die());
        }
        if let Some(f) = d.files.get_mut(name) {
            let len = usize::try_from(len).unwrap_or(usize::MAX);
            let total = f.synced.len() + f.unsynced.len();
            if len < total {
                if len <= f.synced.len() {
                    f.synced.truncate(len);
                    f.unsynced.clear();
                } else {
                    f.unsynced.truncate(len - f.synced.len());
                }
            }
        }
        Ok(())
    }

    fn write_atomic(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        let mut d = self.0.borrow_mut();
        if d.hit()? {
            // Rename is atomic: either the old file or the new one survives.
            if d.rng.chance(500) {
                d.files.insert(
                    name.to_owned(),
                    File {
                        synced: data.to_vec(),
                        unsynced: Vec::new(),
                    },
                );
            }
            return Err(d.die());
        }
        d.files.insert(
            name.to_owned(),
            File {
                synced: data.to_vec(),
                unsynced: Vec::new(),
            },
        );
        Ok(())
    }
}
