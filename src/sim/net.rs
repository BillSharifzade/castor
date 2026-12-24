//! The simulated network: latency, loss, duplication, reordering and partitions.

use super::rng::Rng;

/// Link behaviour. Times are microseconds of virtual time.
#[derive(Clone, Copy, Debug)]
pub struct NetConfig {
    /// Fastest delivery.
    pub min_latency: u64,
    /// Slowest ordinary delivery.
    pub max_latency: u64,
    /// Chance in 1/1000 that a message is lost.
    pub drop_per_mille: u64,
    /// Chance in 1/1000 that a message is delivered twice.
    pub dup_per_mille: u64,
    /// Chance in 1/1000 that a message is held back for up to ten times the maximum latency.
    pub slow_per_mille: u64,
}

/// Who can talk to whom right now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Partition {
    /// Group id per node; nodes in different groups cannot talk. Empty means connected.
    pub groups: Vec<u8>,
    /// Directed links that are cut regardless of groups.
    pub cut: Vec<(usize, usize)>,
}

impl Partition {
    /// Whether nothing is cut.
    pub fn is_healed(&self) -> bool {
        self.groups.is_empty() && self.cut.is_empty()
    }

    /// Whether a message from `from` to `to` is dropped.
    pub fn blocks(&self, from: usize, to: usize) -> bool {
        if self.cut.contains(&(from, to)) {
            return true;
        }
        match (self.groups.get(from), self.groups.get(to)) {
            (Some(a), Some(b)) => a != b,
            _ => false,
        }
    }
}

/// Decide when, and how many times, a message sent now is delivered.
pub fn schedule(cfg: &NetConfig, rng: &mut Rng, now: u64) -> Vec<u64> {
    if rng.chance(cfg.drop_per_mille) {
        return Vec::new();
    }
    let latency = |rng: &mut Rng| {
        let base = rng.range(cfg.min_latency, cfg.max_latency);
        if rng.chance(cfg.slow_per_mille) {
            base + rng.below(cfg.max_latency * 10)
        } else {
            base
        }
    };
    let mut times = vec![now + latency(rng)];
    if rng.chance(cfg.dup_per_mille) {
        times.push(now + latency(rng));
    }
    times
}
