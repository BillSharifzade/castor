//! The simulator: the correct implementation survives, and every injected defect is caught.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use castor::sim::kv::KvWorkload;
use castor::sim::{self, SimConfig};

fn run(seed: u64) -> sim::Outcome {
    sim::run(seed, &SimConfig::from_seed(seed), &KvWorkload::default())
}

/// The fixed set CI runs. A larger run is `castor soak`; see the README for what was actually run.
const CI_SEEDS: std::ops::Range<u64> = 0..60;

#[test]
fn the_correct_implementation_survives_the_fixed_seeds() {
    let mut ops = 0;
    for seed in CI_SEEDS {
        let out = run(seed);
        if let Some(v) = &out.violation {
            panic!(
                "seed {seed} failed: {} at {} us: {}",
                v.kind.name(),
                v.at_us,
                v.detail
            );
        }
        assert!(
            !out.stats.check_unknown,
            "seed {seed}: the checker ran out of budget"
        );
        ops += out.stats.history_ops;
    }
    assert!(
        ops > 10_000,
        "the runs did too little work: {ops} operations"
    );
}

#[test]
fn a_run_is_fully_determined_by_its_seed() {
    for seed in [3, 17, 99] {
        let mut cfg = SimConfig::from_seed(seed);
        cfg.record_trace = true;
        let a = sim::run(seed, &cfg, &KvWorkload::default());
        let b = sim::run(seed, &cfg, &KvWorkload::default());
        assert_eq!(a.trace.events, b.trace.events, "seed {seed}");
        assert_eq!(
            format!("{:?}", a.stats),
            format!("{:?}", b.stats),
            "seed {seed}"
        );
    }
}

#[test]
fn the_runs_really_inject_faults() {
    let mut crashes = 0;
    let mut torn = 0;
    let mut kills = 0;
    let mut partitions = 0;
    let mut snapshots = 0;
    let mut lost = 0;
    let mut unknown = 0;
    for seed in 0..20 {
        let s = run(seed).stats;
        crashes += s.crashes;
        torn += s.torn_writes;
        kills += s.kills;
        partitions += s.partitions;
        snapshots += s.snapshots;
        lost += s.messages_lost;
        unknown += s.ops_unknown;
    }
    assert!(crashes > 50, "{crashes} crashes");
    assert!(torn > 5, "{torn} crashes left a torn or lost tail");
    assert!(kills > 10, "{kills} process kills");
    assert!(
        kills < crashes,
        "{kills} kills of {crashes} crashes: power cuts must remain"
    );
    assert!(partitions > 20, "{partitions} partitions");
    assert!(snapshots > 20, "{snapshots} snapshots");
    assert!(lost > 1000, "{lost} lost messages");
    assert!(unknown > 20, "{unknown} requests with unknown outcome");
}

#[test]
fn the_timeline_renders_in_the_terminal_and_as_svg() {
    let mut cfg = SimConfig::from_seed(5);
    cfg.record_trace = true;
    let out = sim::run(5, &cfg, &KvWorkload::default());
    let text = sim::render::terminal(&out, 80, false);
    assert!(text.contains("seed 5"));
    assert!(text.contains("n1") && text.contains("leader") && text.contains("net"));
    assert!(text.lines().all(|l| l.chars().count() < 140));
    let svg = sim::render::svg(&out);
    assert!(svg.starts_with("<svg") && svg.trim_end().ends_with("</svg>"));
    assert!(svg.contains("#f2cc4d"));
}

#[cfg(feature = "bugs")]
mod bugs {
    use castor::bugs::Bug;
    use castor::sim::ViolationKind as K;

    use super::*;

    /// Each defect, a seed that exposes it, and which check notices. `commit-old-term` is not here:
    /// random seeds never found it, and `figure_8` in `src/raft/tests.rs` covers it.
    const CAUGHT: [(Bug, u64, K); 6] = [
        (Bug::ForgetVote, 439, K::ElectionSafety),
        (Bug::AckBeforeFsync, 9, K::LogDivergence),
        (Bug::StaleRead, 18, K::NotLinearizable),
        (Bug::NoTruncate, 10, K::LogDivergence),
        (Bug::ShortQuorum, 0, K::LogDivergence),
        (Bug::SkipRecoverySync, 579, K::LogDivergence),
    ];

    #[test]
    fn every_injected_defect_is_caught_by_its_seed_and_the_same_seed_passes_without_it() {
        for (bug, seed, kind) in CAUGHT {
            let mut cfg = SimConfig::from_seed(seed);
            cfg.bug = Some(bug);
            let broken = sim::run(seed, &cfg, &KvWorkload::default());
            let v = broken
                .violation
                .unwrap_or_else(|| panic!("{} was not caught at seed {seed}", bug.name()));
            assert_eq!(v.kind, kind, "{} at seed {seed}: {}", bug.name(), v.detail);

            let healthy = run(seed);
            assert!(
                healthy.violation.is_none(),
                "seed {seed} must pass without {}: {:?}",
                bug.name(),
                healthy.violation
            );
        }
    }
}
