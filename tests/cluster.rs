//! Three real `castor` processes: kill the leader with SIGKILL under load.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Client, Cluster, Val, info_field};

type Acked = Arc<Mutex<BTreeMap<String, String>>>;

/// One cluster at a time: the tests measure timing and share the machine's disk.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// Writes unique keys to whichever node is leader, recording only acknowledged writes.
fn writer(id: usize, addrs: Vec<SocketAddr>, stop: Arc<AtomicBool>, acked: Acked) {
    let mut target = 0usize;
    let mut conn: Option<Client> = None;
    let mut n = 0u64;
    while !stop.load(Ordering::Relaxed) {
        if conn.is_none() {
            match Client::connect(addrs[target % addrs.len()]) {
                Ok(mut c) => {
                    c.set_timeout(Duration::from_secs(2));
                    conn = Some(c);
                }
                Err(_) => {
                    target += 1;
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                }
            }
        }
        let key = format!("w{id}:{n}");
        let val = format!("{n}");
        let Some(c) = conn.as_mut() else { continue };
        match c.cmd(&["SET", &key, &val]) {
            Ok(v) if v.is_ok() => {
                acked.lock().unwrap().insert(key, val);
                n += 1;
            }
            Ok(Val::Err(e)) if e.starts_with("MOVED") || e.starts_with("TRYAGAIN") => {
                conn = None;
                target += 1;
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(_) => {
                conn = None;
                n += 1;
            }
            Err(_) => {
                conn = None;
                target += 1;
                n += 1;
            }
        }
    }
}

/// Polls all nodes with a tiny write until one succeeds; returns when it did.
fn first_write_after(addrs: &[SocketAddr], since: Instant, limit: Duration) -> Option<Duration> {
    let mut i = 0usize;
    while since.elapsed() < limit {
        if let Ok(mut c) = Client::connect(addrs[i % addrs.len()]) {
            c.set_timeout(Duration::from_millis(800));
            if let Ok(v) = c.cmd(&["SET", "probe", "x"])
                && v.is_ok()
            {
                return Some(since.elapsed());
            }
        }
        i += 1;
        std::thread::sleep(Duration::from_millis(2));
    }
    None
}

fn verify(cluster: &Cluster, acked: &Acked) {
    let leader = cluster.wait_leader(Duration::from_secs(10));
    let mut c = Client::connect(cluster.nodes[leader].client).unwrap();
    let acked = acked.lock().unwrap();
    let mut missing = Vec::new();
    for (k, v) in acked.iter() {
        match c.cmd(&["GET", k]).unwrap() {
            Val::Bulk(Some(got)) if got == v.as_bytes() => {}
            other => missing.push(format!("{k}: expected {v}, got {other:?}")),
        }
    }
    assert!(
        missing.is_empty(),
        "{} of {} acknowledged writes lost, e.g. {:?}",
        missing.len(),
        acked.len(),
        &missing[..missing.len().min(5)]
    );
}

fn failover_round(base: u16, name: &str, kill_all_after: bool) -> Duration {
    let mut cluster = Cluster::new(name, base, 3);
    cluster.start_all();
    let leader = cluster.wait_leader(Duration::from_secs(10));
    let addrs: Vec<SocketAddr> = cluster.nodes.iter().map(|n| n.client).collect();

    let stop = Arc::new(AtomicBool::new(false));
    let acked: Acked = Arc::default();
    let writers: Vec<_> = (0..8)
        .map(|i| {
            let (a, s, k) = (addrs.clone(), stop.clone(), acked.clone());
            std::thread::spawn(move || writer(i, a, s, k))
        })
        .collect();

    // Load first: the kill must land in the middle of a stream of writes.
    let load_started = Instant::now();
    let before = loop {
        std::thread::sleep(Duration::from_millis(100));
        let n = acked.lock().unwrap().len();
        if n >= 100 || load_started.elapsed() > Duration::from_secs(20) {
            break n;
        }
    };
    assert!(
        before >= 100,
        "load generator only got {before} writes acknowledged in 20 s"
    );
    let killed_at = cluster.kill(leader);
    let recovered = first_write_after(&addrs, killed_at, Duration::from_secs(10))
        .unwrap_or_else(|| panic!("writes never resumed\n{}", cluster.logs()));
    std::thread::sleep(Duration::from_millis(1200));
    stop.store(true, Ordering::Relaxed);
    for w in writers {
        w.join().unwrap();
    }
    let total = acked.lock().unwrap().len();
    assert!(
        total > before,
        "no writes were acknowledged after the failover"
    );
    verify(&cluster, &acked);

    // The old leader comes back, catches up, and the data is still all there.
    cluster.start(leader);
    let t = Instant::now();
    loop {
        let lead = cluster.wait_leader(Duration::from_secs(10));
        let want = cluster
            .info(lead)
            .and_then(|s| info_field(&s, "raft_commit_index"));
        let got = cluster
            .info(leader)
            .and_then(|s| info_field(&s, "raft_applied_index"));
        if want.is_some() && want == got {
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(15),
            "restarted node did not catch up: {want:?} vs {got:?}\n{}",
            cluster.logs()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    if kill_all_after {
        // Every node dies without warning; the cluster must come back with every acknowledged write.
        cluster.kill_all();
        cluster.start_all();
        verify(&cluster, &acked);
    }
    eprintln!(
        "failover: {} writes acknowledged in total, {} before the kill; first write succeeded {} ms after SIGKILL of the leader",
        total,
        before,
        recovered.as_millis()
    );
    recovered
}

#[test]
fn killing_the_leader_loses_no_acknowledged_write_and_writes_resume() {
    let _one = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let runs: usize = std::env::var("CASTOR_FAILOVER_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let mut times = Vec::new();
    for r in 0..runs {
        times.push(failover_round(21404, &format!("failover{r}"), r == 0).as_millis());
    }
    times.sort_unstable();
    eprintln!("failover times in ms, sorted: {times:?}");
    assert!(
        *times.last().unwrap() < 3000,
        "writes took too long to resume: {times:?}"
    );
}

#[test]
fn followers_redirect_clients_to_the_leader() {
    let _one = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut cluster = Cluster::new("redirect", 21410, 3);
    cluster.start_all();
    let leader = cluster.wait_leader(Duration::from_secs(10));
    let follower = (0..3).find(|&i| i != leader).unwrap();
    let want = format!("MOVED 0 {}", cluster.nodes[leader].client);

    // A follower answers TRYAGAIN until it has heard from the leader.
    let mut c = Client::connect(cluster.nodes[follower].client).unwrap();
    let started = Instant::now();
    while c.cmd(&["GET", "k"]).unwrap() != Val::Err(want.clone()) {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "no redirect within 10 s"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(c.cmd(&["SET", "k", "v"]).unwrap(), Val::Err(want.clone()));
    assert_eq!(c.cmd(&["GET", "k"]).unwrap(), Val::Err(want));
    assert_eq!(c.cmd(&["PING"]).unwrap(), Val::Simple("PONG".into()));

    let mut l = Client::connect(cluster.nodes[leader].client).unwrap();
    assert!(l.cmd(&["SET", "k", "v"]).unwrap().is_ok());
    assert_eq!(
        l.cmd(&["GET", "k"]).unwrap(),
        Val::Bulk(Some(b"v".to_vec()))
    );
}

#[test]
fn redis_cli_in_cluster_mode_follows_the_redirect() {
    let _one = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if std::process::Command::new("redis-cli")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("redis-cli not installed; skipping");
        return;
    }
    let mut cluster = Cluster::new("redis-cli-moved", 21414, 3);
    cluster.start_all();
    let leader = cluster.wait_leader(Duration::from_secs(10));
    let follower = (0..3).find(|&i| i != leader).unwrap();
    cluster.wait_follows(follower, Duration::from_secs(10));
    let port = cluster.nodes[follower].client.port().to_string();
    let run = |args: &[&str]| {
        let out = std::process::Command::new("redis-cli")
            .args(["-c", "-p", &port])
            .args(args)
            .output()
            .unwrap();
        let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
        text.push_str(&String::from_utf8_lossy(&out.stderr));
        text.trim().to_owned()
    };
    let reply = run(&["SET", "hello", "world"]);
    assert!(
        reply.ends_with("OK"),
        "follower on port {port} led to {reply:?}\n{}",
        cluster.logs()
    );
    assert_eq!(run(&["GET", "hello"]).lines().last(), Some("world"));
}
