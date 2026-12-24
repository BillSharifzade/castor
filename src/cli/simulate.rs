//! `castor sim` and `castor soak`.

use std::io::IsTerminal;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use castor::bugs::Bug;
use castor::sim::kv::KvWorkload;
use castor::sim::render;
use castor::sim::{self, SimConfig};

use super::args::Args;

fn apply_common(cfg: &mut SimConfig, a: &Args) -> Result<(), String> {
    if let Some(n) = a.number("nodes")? {
        if !(1..=9).contains(&n) {
            return Err("`--nodes` must be between 1 and 9".into());
        }
        cfg.nodes = n as usize;
    }
    if a.has("no-faults") {
        cfg.faults = false;
    }
    if let Some(name) = a.one("bug") {
        let bug = Bug::from_name(name).ok_or_else(|| {
            let all: Vec<_> = Bug::ALL.iter().map(|b| b.name()).collect();
            format!("unknown bug `{name}`; choose one of: {}", all.join(", "))
        })?;
        if !cfg!(feature = "bugs") {
            return Err("this build has no injected bugs; rebuild with `--features bugs`".into());
        }
        cfg.bug = Some(bug);
    }
    Ok(())
}

pub(crate) fn sim(args: &[String]) -> Result<ExitCode, String> {
    let a = Args::parse(args, &["no-color", "no-faults"])?;
    a.only(&[
        "seed",
        "nodes",
        "width",
        "svg",
        "no-color",
        "no-faults",
        "bug",
    ])?;
    let seed = a.number("seed")?.ok_or("`--seed` is required")?;
    let mut cfg = SimConfig::from_seed(seed);
    cfg.record_trace = true;
    apply_common(&mut cfg, &a)?;
    let started = Instant::now();
    let outcome = sim::run(seed, &cfg, &KvWorkload::default());
    let took = started.elapsed();
    let width = match a.number("width")? {
        Some(w) => w as usize,
        None => std::env::var("COLUMNS")
            .ok()
            .and_then(|c| c.parse::<usize>().ok())
            .map_or(100, |c| c.saturating_sub(12)),
    };
    let color = !a.has("no-color")
        && std::env::var_os("NO_COLOR").is_none()
        && std::io::stdout().is_terminal();
    print!("{}", render::terminal(&outcome, width, color));
    eprintln!(
        "simulated in {:.0} ms of real time",
        took.as_secs_f64() * 1e3
    );
    if let Some(path) = a.one("svg") {
        std::fs::write(path, render::svg(&outcome))
            .map_err(|e| format!("cannot write {path}: {e}"))?;
        eprintln!("wrote {path}");
    }
    Ok(if outcome.violation.is_some() {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    })
}

pub(crate) fn soak(args: &[String]) -> Result<ExitCode, String> {
    let a = Args::parse(args, &["no-faults"])?;
    a.only(&["from", "count", "jobs", "nodes", "no-faults", "bug"])?;
    let from = a.number("from")?.unwrap_or(0);
    let count = a.number("count")?.ok_or("`--count` is required")?;
    let jobs = a.number("jobs")?.unwrap_or(2).clamp(1, 16);
    let mut base = SimConfig::from_seed(0);
    apply_common(&mut base, &a)?;
    let explicit_nodes = a.has("nodes");

    let next = Arc::new(AtomicU64::new(0));
    let failures: Arc<Mutex<Vec<(u64, String)>>> = Arc::default();
    let totals: Arc<Mutex<[u64; 7]>> = Arc::default();
    let started = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..jobs {
        let (next, failures, totals, base) =
            (next.clone(), failures.clone(), totals.clone(), base.clone());
        handles.push(std::thread::spawn(move || {
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= count {
                    break;
                }
                let seed = from + i;
                let mut cfg = SimConfig::from_seed(seed);
                cfg.faults = base.faults;
                cfg.bug = base.bug;
                if explicit_nodes {
                    cfg.nodes = base.nodes;
                }
                let out = sim::run(seed, &cfg, &KvWorkload::default());
                if let Ok(mut t) = totals.lock() {
                    t[0] += 1;
                    t[1] += out.stats.history_ops as u64;
                    t[2] += out.stats.crashes;
                    t[3] += out.stats.partitions;
                    t[4] += out.stats.elections;
                    t[5] += out.stats.virtual_us / 1_000;
                    t[6] += u64::from(out.stats.check_unknown);
                }
                if let Some(v) = out.violation
                    && let Ok(mut f) = failures.lock()
                {
                    f.push((
                        seed,
                        format!(
                            "{}: {}",
                            v.kind.name(),
                            v.detail.lines().next().unwrap_or("")
                        ),
                    ));
                }
            }
        }));
    }
    for h in handles {
        let _ = h.join();
    }
    let took = started.elapsed();
    let mut failures = failures
        .lock()
        .map_err(|_| "poisoned lock".to_owned())?
        .clone();
    failures.sort_unstable();
    let t = *totals.lock().map_err(|_| "poisoned lock".to_owned())?;
    println!(
        "seeds run        {} (from {} to {})",
        t[0],
        from,
        from + count.saturating_sub(1)
    );
    println!(
        "real time        {:.1} s on {} threads",
        took.as_secs_f64(),
        jobs
    );
    println!("virtual time     {:.1} hours", t[5] as f64 / 3_600_000.0);
    println!("operations       {} checked for linearizability", t[1]);
    println!(
        "faults           {} crashes, {} partitions, {} elections",
        t[2], t[3], t[4]
    );
    println!("checker budget   exhausted on {} seeds", t[6]);
    println!("failing seeds    {}", failures.len());
    for (seed, why) in failures.iter().take(10) {
        println!("  seed {seed}: {why}");
    }
    Ok(if failures.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    })
}
