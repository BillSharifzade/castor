//! Helpers shared by the integration tests: a blocking RESP client and a cluster of real processes.
#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic
)]

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Val {
    Simple(String),
    Err(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<Val>),
}

impl Val {
    pub fn is_ok(&self) -> bool {
        matches!(self, Val::Simple(s) if s == "OK")
    }
    pub fn text(&self) -> String {
        match self {
            Val::Simple(s) | Val::Err(s) => s.clone(),
            Val::Bulk(Some(b)) => String::from_utf8_lossy(b).into_owned(),
            other => format!("{other:?}"),
        }
    }
}

pub struct Client {
    rd: BufReader<TcpStream>,
}

impl Client {
    pub fn connect(addr: SocketAddr) -> io::Result<Client> {
        let s = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
        s.set_nodelay(true)?;
        s.set_read_timeout(Some(Duration::from_secs(5)))?;
        s.set_write_timeout(Some(Duration::from_secs(5)))?;
        Ok(Client {
            rd: BufReader::new(s),
        })
    }

    pub fn set_timeout(&mut self, d: Duration) {
        let _ = self.rd.get_ref().set_read_timeout(Some(d));
    }

    pub fn send_raw(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.rd.get_mut().write_all(bytes)
    }

    pub fn cmd(&mut self, args: &[&str]) -> io::Result<Val> {
        let mut wire = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            wire.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
        }
        self.send_raw(&wire)?;
        self.read_val()
    }

    pub fn read_val(&mut self) -> io::Result<Val> {
        let mut line = String::new();
        if self.rd.read_line(&mut line)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let line = line.trim_end_matches(['\r', '\n']);
        let (kind, rest) = line.split_at(1.min(line.len()));
        let bad = || io::Error::new(io::ErrorKind::InvalidData, format!("bad reply {line:?}"));
        match kind {
            "+" => Ok(Val::Simple(rest.to_owned())),
            "-" => Ok(Val::Err(rest.to_owned())),
            ":" => Ok(Val::Int(rest.parse().map_err(|_| bad())?)),
            "$" => {
                let n: i64 = rest.parse().map_err(|_| bad())?;
                if n < 0 {
                    return Ok(Val::Bulk(None));
                }
                let mut data = vec![0u8; n as usize + 2];
                self.rd.read_exact(&mut data)?;
                data.truncate(n as usize);
                Ok(Val::Bulk(Some(data)))
            }
            "*" => {
                let n: i64 = rest.parse().map_err(|_| bad())?;
                let mut items = Vec::new();
                for _ in 0..n.max(0) {
                    items.push(self.read_val()?);
                }
                Ok(Val::Array(items))
            }
            _ => Err(bad()),
        }
    }

    /// Whether the server has closed the connection.
    pub fn is_closed(&mut self) -> bool {
        self.set_timeout(Duration::from_secs(3));
        let mut b = [0u8; 1];
        matches!(self.rd.read(&mut b), Ok(0) | Err(_))
    }
}

pub fn info_field(info: &str, key: &str) -> Option<String> {
    info.lines()
        .find_map(|l| l.strip_prefix(key).and_then(|r| r.strip_prefix(':')))
        .map(|v| v.trim().to_owned())
}

pub fn scratch(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub struct NodeProc {
    pub id: u64,
    pub client: SocketAddr,
    pub peer: SocketAddr,
    pub data: PathBuf,
    pub child: Option<Child>,
}

/// Real `castor serve` processes on loopback.
pub struct Cluster {
    pub dir: PathBuf,
    pub nodes: Vec<NodeProc>,
    key_file: PathBuf,
}

impl Cluster {
    /// `n` nodes using ports `base..base + 2n`: client then peer for each node.
    pub fn new(name: &str, base: u16, n: usize) -> Cluster {
        let dir = scratch(name);
        let key_file = dir.join("key");
        std::fs::write(
            &key_file,
            "0123456789abcdef0123456789abcdef-test-cluster-key",
        )
        .unwrap();
        let nodes = (0..n)
            .map(|i| NodeProc {
                id: i as u64 + 1,
                client: SocketAddr::from(([127, 0, 0, 1], base + 2 * i as u16)),
                peer: SocketAddr::from(([127, 0, 0, 1], base + 2 * i as u16 + 1)),
                data: dir.join(format!("node{}", i + 1)),
                child: None,
            })
            .collect();
        Cluster {
            dir,
            nodes,
            key_file,
        }
    }

    pub fn start(&mut self, i: usize) {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_castor"));
        cmd.arg("serve")
            .args(["--id", &self.nodes[i].id.to_string()])
            .args(["--data-dir", self.nodes[i].data.to_str().unwrap()])
            .args(["--key-file", self.key_file.to_str().unwrap()]);
        for n in &self.nodes {
            cmd.args(["--node", &format!("{}={},{}", n.id, n.client, n.peer)]);
        }
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join(format!("node{}.log", i + 1)))
            .unwrap();
        cmd.stdout(Stdio::null()).stderr(log);
        self.nodes[i].child = Some(cmd.spawn().expect("spawn castor"));
    }

    pub fn start_all(&mut self) {
        for i in 0..self.nodes.len() {
            self.start(i);
        }
    }

    /// SIGKILL: no chance to flush anything.
    pub fn kill(&mut self, i: usize) -> Instant {
        let t = Instant::now();
        if let Some(mut c) = self.nodes[i].child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
        t
    }

    pub fn kill_all(&mut self) {
        for i in 0..self.nodes.len() {
            self.kill(i);
        }
    }

    pub fn is_up(&self, i: usize) -> bool {
        self.nodes[i].child.is_some()
    }

    pub fn info(&self, i: usize) -> Option<String> {
        let mut c = Client::connect(self.nodes[i].client).ok()?;
        c.set_timeout(Duration::from_secs(2));
        match c.cmd(&["INFO"]).ok()? {
            Val::Bulk(Some(b)) => Some(String::from_utf8_lossy(&b).into_owned()),
            _ => None,
        }
    }

    pub fn leader(&self) -> Option<usize> {
        (0..self.nodes.len()).filter(|&i| self.is_up(i)).find(|&i| {
            self.info(i)
                .is_some_and(|s| info_field(&s, "raft_role").as_deref() == Some("leader"))
        })
    }

    pub fn wait_leader(&self, within: Duration) -> usize {
        let t = Instant::now();
        loop {
            if let Some(l) = self.leader() {
                return l;
            }
            assert!(
                t.elapsed() < within,
                "no leader after {within:?}\n{}",
                self.logs()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Waits until node `i` knows who leads, so it can redirect.
    pub fn wait_follows(&self, i: usize, within: Duration) {
        let t = Instant::now();
        while self
            .info(i)
            .and_then(|s| info_field(&s, "raft_leader_id"))
            .is_none_or(|l| l == "0")
        {
            assert!(
                t.elapsed() < within,
                "node {} knows no leader after {within:?}\n{}",
                i + 1,
                self.logs()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn logs(&self) -> String {
        let mut out = String::new();
        for i in 0..self.nodes.len() {
            let p = self.dir.join(format!("node{}.log", i + 1));
            out.push_str(&format!(
                "--- node {} ---\n{}\n",
                i + 1,
                std::fs::read_to_string(p).unwrap_or_default()
            ));
        }
        out
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.kill_all();
        if std::env::var_os("CASTOR_KEEP_TEST_DATA").is_none() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}
