//! The RESP and peer ports under normal and hostile input, with the server running in-process.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use castor::server::{self, NodeAddr, ServerConfig};
use common::{Client, Val, info_field, scratch};

struct Running {
    rt: tokio::runtime::Runtime,
    handle: Option<server::Handle>,
    client: SocketAddr,
    peer: SocketAddr,
    dir: std::path::PathBuf,
    keep_dir: bool,
}

impl Running {
    fn start(name: &str, base: u16, tweak: impl FnOnce(&mut ServerConfig)) -> Running {
        Running::start_in(scratch(name), base, tweak)
    }

    fn start_in(
        dir: std::path::PathBuf,
        base: u16,
        tweak: impl FnOnce(&mut ServerConfig),
    ) -> Running {
        let client = SocketAddr::from(([127, 0, 0, 1], base));
        let peer = SocketAddr::from(([127, 0, 0, 1], base + 1));
        let mut cfg = ServerConfig::new(
            1,
            vec![NodeAddr {
                id: 1,
                client,
                peer,
            }],
            dir.join("data"),
            b"0123456789abcdef-network-test-key".to_vec(),
        );
        tweak(&mut cfg);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let handle = rt.block_on(server::start(cfg)).unwrap();
        let mut r = Running {
            rt,
            handle: Some(handle),
            client,
            peer,
            dir,
            keep_dir: false,
        };
        r.wait_ready();
        r
    }

    fn wait_ready(&mut self) {
        let t = Instant::now();
        loop {
            if let Ok(mut c) = Client::connect(self.client)
                && let Ok(Val::Bulk(Some(b))) = c.cmd(&["INFO"])
                && info_field(&String::from_utf8_lossy(&b), "raft_role").as_deref()
                    == Some("leader")
            {
                return;
            }
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "server never became leader"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn client(&self) -> Client {
        Client::connect(self.client).unwrap()
    }

    fn stop(&mut self) {
        if let Some(h) = self.handle.take() {
            self.rt.block_on(h.shutdown());
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stop();
        if !self.keep_dir {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

fn bulk(s: &str) -> Val {
    Val::Bulk(Some(s.as_bytes().to_vec()))
}

#[test]
fn the_command_set_behaves_like_redis() {
    let s = Running::start("resp-commands", 41400, |_| {});
    let mut c = s.client();
    let mut cmd = |a: &[&str]| c.cmd(a).unwrap();

    assert_eq!(cmd(&["PING"]), Val::Simple("PONG".into()));
    assert_eq!(cmd(&["PING", "hello"]), bulk("hello"));
    assert_eq!(cmd(&["ECHO", "x y"]), bulk("x y"));
    assert_eq!(cmd(&["get", "a"]), Val::Bulk(None));
    assert!(cmd(&["SET", "a", "1"]).is_ok());
    assert_eq!(cmd(&["SET", "a", "2", "NX"]), Val::Bulk(None));
    assert_eq!(cmd(&["SET", "b", "2", "XX"]), Val::Bulk(None));
    assert!(cmd(&["SET", "b", "2", "NX"]).is_ok());
    assert!(cmd(&["SET", "b", "3", "xx"]).is_ok());
    assert_eq!(cmd(&["GET", "b"]), bulk("3"));
    assert_eq!(cmd(&["INCR", "a"]), Val::Int(2));
    assert_eq!(cmd(&["INCRBY", "a", "40"]), Val::Int(42));
    assert_eq!(cmd(&["DECR", "a"]), Val::Int(41));
    assert_eq!(cmd(&["DECRBY", "a", "50"]), Val::Int(-9));
    assert_eq!(cmd(&["INCR", "fresh"]), Val::Int(1));
    assert_eq!(
        cmd(&["MGET", "a", "nope", "b"]),
        Val::Array(vec![bulk("-9"), Val::Bulk(None), bulk("3")])
    );
    assert_eq!(cmd(&["EXISTS", "a", "b", "b", "nope"]), Val::Int(3));
    assert!(cmd(&["MSET", "x", "1", "y", "2"]).is_ok());
    assert_eq!(cmd(&["DBSIZE"]), Val::Int(5));
    assert_eq!(cmd(&["DEL", "x", "y", "nope"]), Val::Int(2));
    assert_eq!(cmd(&["DBSIZE"]), Val::Int(3));
    assert!(cmd(&["SET", "text", "hello"]).is_ok());
    assert_eq!(
        cmd(&["INCR", "text"]),
        Val::Err("ERR value is not an integer or out of range".into())
    );
    assert!(cmd(&["SET", "big", "9223372036854775807"]).is_ok());
    assert!(matches!(cmd(&["INCR", "big"]), Val::Err(e) if e.contains("overflow")));
    assert!(matches!(cmd(&["GET"]), Val::Err(e) if e.contains("wrong number of arguments")));
    assert!(matches!(cmd(&["NOSUCH", "a"]), Val::Err(e) if e.contains("unknown command")));
    assert!(matches!(cmd(&["SET", "k", "v", "EX", "5"]), Val::Err(e) if e.contains("expiry")));
    let info = cmd(&["INFO"]).text();
    assert_eq!(info_field(&info, "raft_role").as_deref(), Some("leader"));
    assert_eq!(info_field(&info, "keys").as_deref(), Some("5"));
}

#[test]
fn values_are_binary_safe_and_pipelines_keep_their_order() {
    let s = Running::start("resp-pipeline", 41402, |_| {});
    let mut c = s.client();
    let blob: Vec<u8> = (0..=255u8).chain(*b"\r\n$3\r\n").collect();
    let mut wire = format!("*3\r\n$3\r\nSET\r\n$4\r\nblob\r\n${}\r\n", blob.len()).into_bytes();
    wire.extend_from_slice(&blob);
    wire.extend_from_slice(b"\r\n*2\r\n$3\r\nGET\r\n$4\r\nblob\r\n");
    c.send_raw(&wire).unwrap();
    assert!(c.read_val().unwrap().is_ok());
    assert_eq!(c.read_val().unwrap(), Val::Bulk(Some(blob)));

    let mut wire = Vec::new();
    for i in 0..500 {
        wire.extend_from_slice(
            format!(
                "*2\r\n$4\r\nINCR\r\n$7\r\ncounter\r\n*2\r\n$4\r\nECHO\r\n${}\r\n{i}\r\n",
                i.to_string().len()
            )
            .as_bytes(),
        );
    }
    c.send_raw(&wire).unwrap();
    for i in 0..500 {
        assert_eq!(c.read_val().unwrap(), Val::Int(i + 1));
        assert_eq!(c.read_val().unwrap(), bulk(&i.to_string()));
    }
}

#[test]
fn a_pipelined_read_sees_the_write_before_it() {
    let s = Running::start("resp-order", 41414, |_| {});
    let mut c = s.client();
    let mut wire = Vec::new();
    for i in 0..300 {
        let v = i.to_string();
        wire.extend_from_slice(
            format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n{v}\r\n", v.len()).as_bytes(),
        );
        wire.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n");
    }
    c.send_raw(&wire).unwrap();
    for i in 0..300 {
        assert!(c.read_val().unwrap().is_ok());
        assert_eq!(
            c.read_val().unwrap(),
            bulk(&i.to_string()),
            "GET after SET {i}"
        );
    }
}

#[test]
fn acknowledged_writes_survive_a_restart_from_snapshot_and_log() {
    let mut s = Running::start("resp-restart", 41404, |c| c.snapshot_threshold = 20);
    {
        let mut c = s.client();
        for i in 0..100 {
            assert!(
                c.cmd(&["SET", &format!("k{i}"), &format!("v{i}")])
                    .unwrap()
                    .is_ok()
            );
        }
        assert_eq!(c.cmd(&["INCRBY", "n", "7"]).unwrap(), Val::Int(7));
        let info = c.cmd(&["INFO"]).unwrap().text();
        let snaps: u64 = info_field(&info, "snapshots_taken")
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            snaps >= 3,
            "expected the log to have been compacted, got {snaps} snapshots"
        );
    }
    s.stop();
    let dir = s.dir.clone();
    s.keep_dir = true;
    drop(s);

    let mut again = Running::start_in(dir, 41404, |c| c.snapshot_threshold = 20);
    let mut c = again.client();
    for i in 0..100 {
        assert_eq!(
            c.cmd(&["GET", &format!("k{i}")]).unwrap(),
            bulk(&format!("v{i}")),
            "k{i} after restart"
        );
    }
    assert_eq!(c.cmd(&["INCRBY", "n", "1"]).unwrap(), Val::Int(8));
    again.keep_dir = false;
}

#[test]
fn hostile_client_input_is_refused_and_the_server_keeps_serving() {
    let s = Running::start("resp-hostile", 41406, |c| {
        c.request_timeout = Duration::from_secs(1)
    });
    let attacks: Vec<(&str, Vec<u8>)> = vec![
        ("bulk length bomb", b"*1\r\n$9999999999999\r\n".to_vec()),
        ("negative bulk", b"*1\r\n$-5\r\n".to_vec()),
        ("array count bomb", b"*99999999\r\n".to_vec()),
        ("non-numeric count", b"*abc\r\n".to_vec()),
        ("wrong element type", b"*1\r\n:5\r\n".to_vec()),
        ("missing terminator", b"*1\r\n$3\r\nabcXY".to_vec()),
        (
            "endless header",
            [b"*1\r\n$".as_slice(), &[b'9'; 5000]].concat(),
        ),
        ("endless inline line", vec![b'a'; 200_000]),
        (
            "binary noise",
            (0..4096u32)
                .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
                .collect(),
        ),
        ("oversized command", {
            let mut v = Vec::new();
            for _ in 0..3 {
                v.extend_from_slice(b"*1\r\n$4000000\r\n");
                v.extend(std::iter::repeat_n(b'x', 4_000_000));
                v.extend_from_slice(b"\r\n");
            }
            v
        }),
    ];
    for (name, bytes) in attacks {
        let mut raw = TcpStream::connect(s.client).unwrap();
        raw.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let _ = raw.write_all(&bytes);
        let mut reply = Vec::new();
        let _ = raw.read_to_end(&mut reply);
        let text = String::from_utf8_lossy(&reply);
        assert!(
            text.starts_with("-ERR Protocol error")
                || text.is_empty()
                || text.starts_with("-ERR unknown command"),
            "{name}: {text:?}"
        );
        let mut ok = s.client();
        assert_eq!(
            ok.cmd(&["PING"]).unwrap(),
            Val::Simple("PONG".into()),
            "server stopped serving after: {name}"
        );
    }
}

#[test]
fn a_client_that_stalls_mid_command_is_disconnected() {
    let s = Running::start("resp-slowloris", 41408, |c| {
        c.request_timeout = Duration::from_millis(500)
    });
    let mut raw = TcpStream::connect(s.client).unwrap();
    raw.write_all(b"*2\r\n$3\r\nGET\r\n$5\r\nab").unwrap();
    let t = Instant::now();
    raw.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut b = [0u8; 8];
    assert!(matches!(raw.read(&mut b), Ok(0) | Err(_)));
    assert!(
        t.elapsed() < Duration::from_secs(4),
        "took {:?}",
        t.elapsed()
    );
}

#[test]
fn the_connection_limit_is_enforced() {
    let s = Running::start("resp-limit", 41410, |c| c.max_clients = 3);
    // The start-up probe's connection may still be closing; keep trying until three are held.
    let started = Instant::now();
    let mut held: Vec<Client> = Vec::new();
    while held.len() < 3 {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "could not hold 3 connections"
        );
        if let Ok(mut c) = Client::connect(s.client)
            && c.cmd(&["PING"]).is_ok()
        {
            held.push(c);
        } else {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    let mut extra = Client::connect(s.client).unwrap();
    assert!(
        extra.cmd(&["PING"]).is_err(),
        "a fourth connection must be refused"
    );
    drop(held);
    std::thread::sleep(Duration::from_millis(200));
    assert!(s.client().cmd(&["PING"]).is_ok());
}

#[test]
fn hostile_peer_connections_are_refused_and_do_not_disturb_clients() {
    let s = Running::start("peer-hostile", 41412, |_| {});
    let mut hello_wrong_tag = b"CSTR\x01".to_vec();
    hello_wrong_tag.extend_from_slice(&1u64.to_le_bytes());
    hello_wrong_tag.extend_from_slice(&[7u8; 16]);
    let attacks: Vec<(&str, Vec<u8>)> = vec![
        ("http", b"GET / HTTP/1.1\r\nHost: x\r\n\r\n".to_vec()),
        ("noise", vec![0xA5; 4096]),
        ("magic only", b"CSTR\x01".to_vec()),
        (
            "unknown node id",
            [b"CSTR\x01".as_slice(), &77u64.to_le_bytes(), &[1u8; 16]].concat(),
        ),
        (
            "own node id",
            [b"CSTR\x01".as_slice(), &1u64.to_le_bytes(), &[1u8; 16]].concat(),
        ),
        (
            "valid hello, forged tag",
            [
                hello_wrong_tag.as_slice(),
                &[0u8; 8 + 16 + 32][..0],
                &[9u8; 32],
            ]
            .concat(),
        ),
    ];
    for (name, bytes) in attacks {
        let mut raw = TcpStream::connect(s.peer).unwrap();
        raw.set_read_timeout(Some(Duration::from_secs(8))).unwrap();
        let _ = raw.write_all(&bytes);
        let mut reply = Vec::new();
        let _ = raw.read_to_end(&mut reply);
        assert!(
            reply.len() <= 8 + 16 + 32,
            "{name}: unexpected reply of {} bytes",
            reply.len()
        );
        assert_eq!(
            s.client().cmd(&["PING"]).unwrap(),
            Val::Simple("PONG".into()),
            "after {name}"
        );
    }
}
