//! What happens where the server meets the disk, with real processes: a second server on one data
//! directory, a directory that belongs to another node, damaged log files, a key that is not text.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::{Client, Cluster, Val};

/// The tests share ports 41416 to 41419, so they run one at a time.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

fn one_at_a_time() -> std::sync::MutexGuard<'static, ()> {
    ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Run `castor` with `args` until it exits (it is killed if it does not within 20 s).
fn run_to_exit(args: &[String], dir: &Path) -> (ExitStatus, String) {
    let log = dir.join("extra.log");
    let _ = std::fs::remove_file(&log);
    let f = std::fs::File::create(&log).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_castor"))
        .args(args)
        .stdout(Stdio::null())
        .stderr(f)
        .spawn()
        .unwrap();
    let started = Instant::now();
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        if started.elapsed() > Duration::from_secs(20) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("castor did not exit: {args:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    (status, std::fs::read_to_string(log).unwrap_or_default())
}

fn serve_args(id: u64, members: &[(u64, u16)], data: &Path, key: &Path) -> Vec<String> {
    let mut a: Vec<String> = vec![
        "serve".into(),
        "--id".into(),
        id.to_string(),
        "--data-dir".into(),
        data.to_str().unwrap().into(),
        "--key-file".into(),
        key.to_str().unwrap().into(),
    ];
    for &(mid, port) in members {
        a.push("--node".into());
        a.push(format!("{mid}=127.0.0.1:{port},127.0.0.1:{}", port + 1));
    }
    a
}

fn set(c: &mut Client, k: &str, v: &str) {
    assert!(c.cmd(&["SET", k, v]).unwrap().is_ok(), "SET {k}");
}

fn get(c: &mut Client, k: &str) -> Val {
    c.cmd(&["GET", k]).unwrap()
}

fn bulk(s: &str) -> Val {
    Val::Bulk(Some(s.as_bytes().to_vec()))
}

fn wait_up(c: &Cluster, within: Duration) {
    c.wait_leader(within);
}

#[test]
fn a_second_server_on_the_same_directory_is_refused_and_the_log_is_untouched() {
    let _one = one_at_a_time();
    let mut c = Cluster::new("storage-lock", 41416, 1);
    c.start(0);
    wait_up(&c, Duration::from_secs(10));
    let mut cl = Client::connect(c.nodes[0].client).unwrap();
    for i in 0..50 {
        set(&mut cl, &format!("k{i}"), &format!("v{i}"));
    }
    let wal = c.nodes[0].data.join("wal");
    let before = std::fs::read(&wal).unwrap();
    let key = c.dir.join("key");
    let data = c.nodes[0].data.clone();

    // The mistake: the same command a second time. It must stop at the lock, before it binds or reads.
    let same = serve_args(1, &[(1, 41416)], &data, &key);
    let (status, stderr) = run_to_exit(&same, &c.dir);
    assert!(!status.success());
    assert!(
        stderr.contains("in use by another process"),
        "the refusal should name the lock, got: {stderr}"
    );
    // The same mistake with different ports.
    let other_ports = serve_args(1, &[(1, 41418)], &data, &key);
    let (status, stderr) = run_to_exit(&other_ports, &c.dir);
    assert!(!status.success());
    assert!(stderr.contains("in use by another process"), "{stderr}");

    // The first server never noticed, and nothing was cut from its log.
    let after = std::fs::read(&wal).unwrap();
    assert!(after.starts_with(&before), "the log must only grow");
    assert_eq!(get(&mut cl, "k49"), bulk("v49"));
    set(&mut cl, "after", "still serving");

    // It also recovers everything after a kill.
    drop(cl);
    c.kill(0);
    c.start(0);
    wait_up(&c, Duration::from_secs(10));
    let mut cl = Client::connect(c.nodes[0].client).unwrap();
    assert_eq!(get(&mut cl, "k0"), bulk("v0"));
    assert_eq!(get(&mut cl, "after"), bulk("still serving"));
}

#[test]
fn a_directory_cannot_be_started_as_another_node_or_in_another_cluster() {
    let _one = one_at_a_time();
    let mut c = Cluster::new("storage-identity", 41416, 1);
    c.start(0);
    wait_up(&c, Duration::from_secs(10));
    let mut cl = Client::connect(c.nodes[0].client).unwrap();
    set(&mut cl, "k", "v");
    drop(cl);
    c.kill(0);
    let key = c.dir.join("key");
    let data = c.nodes[0].data.clone();

    let as_node_2 = serve_args(2, &[(1, 41416), (2, 41418)], &data, &key);
    let (status, stderr) = run_to_exit(&as_node_2, &c.dir);
    assert!(!status.success());
    assert!(
        stderr.contains("belongs to node 1 of cluster [1]")
            && stderr.contains("node 2 of cluster [1,2]"),
        "{stderr}"
    );
    let bigger_cluster = serve_args(1, &[(1, 41416), (2, 41418)], &data, &key);
    let (status, stderr) = run_to_exit(&bigger_cluster, &c.dir);
    assert!(!status.success());
    assert!(
        stderr.contains("belongs to node 1 of cluster [1]"),
        "{stderr}"
    );

    // A log without its identity record is not trusted either.
    std::fs::remove_file(data.join("identity")).unwrap();
    let same = serve_args(1, &[(1, 41416)], &data, &key);
    let (status, stderr) = run_to_exit(&same, &c.dir);
    assert!(!status.success());
    assert!(stderr.contains("no `identity` record"), "{stderr}");
}

#[test]
fn damage_in_old_synced_data_is_refused_but_a_damaged_last_record_is_cut() {
    let _one = one_at_a_time();
    let mut c = Cluster::new("storage-damage", 41416, 1);
    c.start(0);
    wait_up(&c, Duration::from_secs(10));
    let mut cl = Client::connect(c.nodes[0].client).unwrap();
    for i in 0..40 {
        set(&mut cl, &format!("k{i}"), &format!("value number {i}"));
    }
    drop(cl);
    c.kill(0);
    let key = c.dir.join("key");
    let data = c.nodes[0].data.clone();
    let wal = data.join("wal");
    let original = std::fs::read(&wal).unwrap();
    let args = serve_args(1, &[(1, 41416)], &data, &key);

    // A bit flipped near the start, in bytes that were synced long ago: refuse to start.
    let mut damaged = original.clone();
    damaged[60] ^= 0x10;
    std::fs::write(&wal, &damaged).unwrap();
    let (status, stderr) = run_to_exit(&args, &c.dir);
    assert!(!status.success());
    assert!(
        stderr.contains("damaged at offset") && stderr.contains("rebuild it from its peers"),
        "{stderr}"
    );
    assert_eq!(
        std::fs::read(&wal).unwrap(),
        damaged,
        "a refused start must not touch the log"
    );

    // Put the byte back and the same directory starts and has everything.
    std::fs::write(&wal, &original).unwrap();
    c.start(0);
    wait_up(&c, Duration::from_secs(10));
    let mut cl = Client::connect(c.nodes[0].client).unwrap();
    assert_eq!(get(&mut cl, "k39"), bulk("value number 39"));
    drop(cl);
    c.kill(0);

    // A bit flipped in the very last record looks exactly like a torn write and is cut.
    let mut tail = original.clone();
    let last = tail.len() - 2;
    tail[last] ^= 0x10;
    std::fs::write(&wal, &tail).unwrap();
    c.start(0);
    wait_up(&c, Duration::from_secs(10));
    let mut cl = Client::connect(c.nodes[0].client).unwrap();
    assert_eq!(get(&mut cl, "k0"), bulk("value number 0"));
    assert_eq!(
        get(&mut cl, "k39"),
        Val::Bulk(None),
        "the last write was in the damaged record"
    );
    let log = std::fs::read_to_string(c.dir.join("node1.log")).unwrap();
    assert!(log.contains("damaged bytes from the log tail"), "{log}");
}

#[test]
fn a_key_file_that_is_not_text_is_rejected() {
    let _one = one_at_a_time();
    let c = Cluster::new("storage-key", 41416, 1);
    let key = c.dir.join("binary-key");
    std::fs::write(&key, [0xffu8, 0xfe, 0x80, 0x81].repeat(8)).unwrap();
    let args = serve_args(1, &[(1, 41416)], &c.nodes[0].data, &key);
    let (status, stderr) = run_to_exit(&args, &c.dir);
    assert!(!status.success());
    assert!(stderr.contains("not valid text"), "{stderr}");
}

#[test]
fn the_real_file_system_creates_nested_directories_and_syncs_files_it_did_not_write() {
    use castor::fs::{DirFs, Fs};
    let base = common::scratch("storage-dirfs");
    let dir = base.join("a/b/c");
    let mut fs = DirFs::open(&dir).unwrap();
    assert!(dir.is_dir());
    // Bytes left by an earlier process are synced too, and a file that does not exist is not an error.
    std::fs::write(dir.join("wal"), b"left behind").unwrap();
    fs.sync("wal").unwrap();
    fs.sync("missing").unwrap();
    assert_eq!(
        fs.read("wal").unwrap().as_deref(),
        Some(&b"left behind"[..])
    );
    assert_eq!(fs.read("missing").unwrap(), None);
    drop(fs);
    let _ = std::fs::remove_dir_all(base);
}
