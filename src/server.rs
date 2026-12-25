//! The network server: RESP clients on one port, authenticated peers on another.
//!
//! One OS thread owns the [`Node`] and does all disk I/O, so the log is only ever touched by
//! one thread and everything that arrives while an fsync is running is committed by the
//! next one (group commit). Tokio tasks do the sockets and talk to that thread over channels.

use std::collections::HashMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::timeout;

use crate::codec::{decode_message, encode_message};
use crate::commands::{self, Action};
use crate::fs::DirFs;
use crate::kv::{KvReply, KvStore};
use crate::node::{Node, NodeConfig, Output, Reply, Token};
use crate::peer;
use crate::raft::{self, Message, NodeId, Role};
use crate::resp::{self, Limits};

/// Addresses of one cluster member.
#[derive(Clone, Debug)]
pub struct NodeAddr {
    /// Node id (non-zero, unique).
    pub id: NodeId,
    /// Where RESP clients connect.
    pub client: SocketAddr,
    /// Where peers connect.
    pub peer: SocketAddr,
}

/// Everything needed to start a server.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// This node's id; must appear in `nodes`.
    pub id: NodeId,
    /// The whole cluster, including this node. Membership is fixed.
    pub nodes: Vec<NodeAddr>,
    /// Directory for the log and snapshot.
    pub data_dir: PathBuf,
    /// Shared secret for peer authentication.
    pub key: Vec<u8>,
    /// Entries between snapshots.
    pub snapshot_threshold: u64,
    /// Milliseconds per Raft tick.
    pub tick_ms: u64,
    /// Shortest election timeout in ticks; each wait is a random length up to twice this. A leader
    /// sends no heartbeat while it waits for its disk, so this must be longer than the disk's
    /// worst `fsync`, or a healthy leader gets replaced.
    pub election_ticks: u64,
    /// Heartbeat interval in ticks.
    pub heartbeat_ticks: u64,
    /// Most simultaneous client connections.
    pub max_clients: usize,
    /// How long a client may take to finish sending a command, and how long a command may wait for its answer.
    pub request_timeout: Duration,
}

impl ServerConfig {
    /// Defaults: 10 ms ticks, 300 to 600 ms elections, snapshot every 50,000 entries.
    pub fn new(id: NodeId, nodes: Vec<NodeAddr>, data_dir: PathBuf, key: Vec<u8>) -> ServerConfig {
        ServerConfig {
            id,
            nodes,
            data_dir,
            key,
            snapshot_threshold: 50_000,
            tick_ms: 10,
            election_ticks: 30,
            heartbeat_ticks: 3,
            max_clients: 1024,
            request_timeout: Duration::from_secs(10),
        }
    }
}

enum Event {
    Tick(u64),
    Peer(Message),
    Write(Vec<u8>, oneshot::Sender<Reply>),
    Read(Vec<u8>, oneshot::Sender<Reply>),
    Info(oneshot::Sender<String>),
}

struct Shared {
    tx: mpsc::Sender<Event>,
    nodes: Vec<NodeAddr>,
    limits: Limits,
    request_timeout: Duration,
}

fn io_err(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg.into())
}

/// A running server. Dropping it does not stop it; call [`Handle::shutdown`].
#[derive(Debug)]
pub struct Handle {
    tx: mpsc::Sender<Event>,
    stop: tokio::sync::watch::Sender<bool>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// Client address actually bound.
    pub client_addr: SocketAddr,
    /// Peer address actually bound.
    pub peer_addr: SocketAddr,
}

impl Handle {
    /// Stop accepting connections and stop the node thread. Everything acknowledged is already on disk.
    pub async fn shutdown(mut self) {
        let _ = self.stop.send(true);
        drop(self.tx);
        if let Some(t) = self.thread.take() {
            let _ = tokio::task::spawn_blocking(move || t.join()).await;
        }
    }
}

/// The lock on the data directory, released when this is dropped.
///
/// Closing the file is not enough. If another thread is starting a program at that moment, the
/// child holds a copy of every descriptor until it runs `exec`, and the lock lives as long as any
/// copy does. Unlocking releases it at once.
struct DirLock(File);

impl Drop for DirLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Take an exclusive lock on the data directory for as long as the returned value lives.
///
/// Two processes on one directory would each read the log while the other appends, take a
/// partial record for a torn tail and cut it off. The lock is taken before anything is read.
fn lock_data_dir(dir: &Path) -> io::Result<DirLock> {
    let path = dir.join("lock");
    let file = OpenOptions::new().create(true).append(true).open(&path)?;
    match file.try_lock() {
        Ok(()) => Ok(DirLock(file)),
        Err(TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            format!(
                "data directory {} is in use by another process (it holds the lock on {})",
                dir.display(),
                path.display()
            ),
        )),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

/// Recover from disk and start serving.
///
/// The order matters: lock the data directory, bind both ports, and only then read the log,
/// because recovery may cut the file and a second server on the same directory must never get
/// that far.
pub async fn start(cfg: ServerConfig) -> io::Result<Handle> {
    if cfg.key.len() < peer::MIN_KEY_LEN {
        return Err(io_err(format!(
            "the shared key must be at least {} bytes",
            peer::MIN_KEY_LEN
        )));
    }
    let me = cfg
        .nodes
        .iter()
        .find(|n| n.id == cfg.id)
        .cloned()
        .ok_or_else(|| io_err("this node's id is not in the cluster list"))?;
    let voters: Vec<NodeId> = cfg.nodes.iter().map(|n| n.id).collect();

    let fs = DirFs::open(&cfg.data_dir)?;
    let lock = lock_data_dir(&cfg.data_dir)?;
    let client_listener = TcpListener::bind(me.client).await?;
    let peer_listener = TcpListener::bind(me.peer).await?;
    let client_addr = client_listener.local_addr()?;
    let peer_addr = peer_listener.local_addr()?;

    let mut rc = raft::Config::new(cfg.id, voters);
    rc.election_ticks = cfg.election_ticks;
    rc.heartbeat_ticks = cfg.heartbeat_ticks;
    let mut nc = NodeConfig::new(rc);
    nc.snapshot_threshold = cfg.snapshot_threshold;
    let node = Node::open(nc, KvStore::new(), fs).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("data directory {}: {e}", cfg.data_dir.display()),
        )
    })?;
    let discarded = node.stats().recovered_discarded_bytes;
    let st = node.status();
    eprintln!(
        "castor node {}: recovered term {}, {} log entries after snapshot {}{}",
        cfg.id,
        st.term,
        st.last_index - st.snapshot_index,
        st.snapshot_index,
        if discarded > 0 {
            format!(", cut {discarded} damaged bytes from the log tail")
        } else {
            String::new()
        }
    );

    let (tx, rx) = mpsc::channel::<Event>(16 * 1024);
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);

    let mut outbound: HashMap<NodeId, mpsc::Sender<Message>> = HashMap::new();
    for n in cfg.nodes.iter().filter(|n| n.id != cfg.id) {
        let (otx, orx) = mpsc::channel::<Message>(8 * 1024);
        outbound.insert(n.id, otx);
        tokio::spawn(outbound_task(
            n.clone(),
            cfg.id,
            cfg.key.clone(),
            orx,
            stop_rx.clone(),
        ));
    }

    let nodes = cfg.nodes.clone();
    let info_nodes = nodes.clone();
    let thread = std::thread::Builder::new()
        .name(format!("castor-node-{}", cfg.id))
        .spawn(move || {
            // The lock is released when the node thread ends, not when the handle is dropped.
            let _lock = lock;
            node_loop(node, rx, outbound, info_nodes);
        })?;

    let shared = Arc::new(Shared {
        tx: tx.clone(),
        nodes: nodes.clone(),
        limits: Limits::default(),
        request_timeout: cfg.request_timeout,
    });
    tokio::spawn(tick_task(tx.clone(), cfg.tick_ms, stop_rx.clone()));
    tokio::spawn(client_listener_task(
        client_listener,
        shared.clone(),
        cfg.max_clients,
        stop_rx.clone(),
    ));
    tokio::spawn(peer_listener_task(
        peer_listener,
        shared,
        cfg.id,
        cfg.key,
        nodes,
        stop_rx,
    ));
    eprintln!(
        "castor node {}: clients on {client_addr}, peers on {peer_addr}",
        cfg.id
    );
    Ok(Handle {
        tx,
        stop: stop_tx,
        thread: Some(thread),
        client_addr,
        peer_addr,
    })
}

// ----- the node thread ---------------------------------------------------------------------------

fn node_loop(
    mut node: Node<KvStore, DirFs>,
    mut rx: mpsc::Receiver<Event>,
    outbound: HashMap<NodeId, mpsc::Sender<Message>>,
    nodes: Vec<NodeAddr>,
) {
    let mut waiters: HashMap<Token, oneshot::Sender<Reply>> = HashMap::new();
    let mut next_token: Token = 1;
    let mut infos: Vec<oneshot::Sender<String>> = Vec::new();
    while let Some(first) = rx.blocking_recv() {
        let mut ev = Some(first);
        let mut batch = 0;
        while let Some(e) = ev.take() {
            match e {
                Event::Tick(entropy) => node.tick(entropy),
                Event::Peer(m) => node.recv(m),
                Event::Write(cmd, reply) => {
                    waiters.insert(next_token, reply);
                    node.write(next_token, cmd);
                    next_token += 1;
                }
                Event::Read(query, reply) => {
                    waiters.insert(next_token, reply);
                    node.read(next_token, query);
                    next_token += 1;
                }
                Event::Info(reply) => infos.push(reply),
            }
            batch += 1;
            if batch < 4096 {
                ev = rx.try_recv().ok();
            }
        }
        match node.flush() {
            Ok(out) => dispatch(out, &outbound, &mut waiters),
            Err(e) => {
                eprintln!("castor: fatal storage error, stopping: {e}");
                std::process::exit(1);
            }
        }
        for reply in infos.drain(..) {
            let _ = reply.send(info_text(&node, &nodes));
        }
    }
}

fn dispatch(
    out: Output,
    outbound: &HashMap<NodeId, mpsc::Sender<Message>>,
    waiters: &mut HashMap<Token, oneshot::Sender<Reply>>,
) {
    for m in out.messages {
        if let Some(q) = outbound.get(&m.to) {
            let _ = q.try_send(m);
        }
    }
    for (token, reply) in out.replies {
        if let Some(w) = waiters.remove(&token) {
            let _ = w.send(reply);
        }
    }
}

fn info_text(node: &Node<KvStore, DirFs>, nodes: &[NodeAddr]) -> String {
    let st = node.status();
    let stats = node.stats();
    let leader_addr = st
        .leader
        .and_then(|l| nodes.iter().find(|n| n.id == l))
        .map_or_else(String::new, |n| n.client.to_string());
    format!(
        "# Server\r\ncastor_version:{}\r\nnode_id:{}\r\n\
         # Replication\r\nrole:{}\r\nraft_role:{}\r\nraft_term:{}\r\nraft_leader_id:{}\r\nraft_leader_addr:{}\r\n\
         raft_commit_index:{}\r\nraft_applied_index:{}\r\nraft_last_index:{}\r\nraft_snapshot_index:{}\r\n\
         # Persistence\r\nlog_fsyncs:{}\r\nsnapshots_taken:{}\r\nrecovered_discarded_bytes:{}\r\n\
         # Stats\r\ncommands_applied:{}\r\n\
         # Keyspace\r\nkeys:{}\r\n",
        env!("CARGO_PKG_VERSION"),
        node.id(),
        if st.role == Role::Leader {
            "master"
        } else {
            "slave"
        },
        st.role.name(),
        st.term,
        st.leader.unwrap_or(0),
        leader_addr,
        st.commit,
        st.applied,
        st.last_index,
        st.snapshot_index,
        stats.syncs,
        stats.snapshots,
        stats.recovered_discarded_bytes,
        stats.applied_commands,
        node.state_machine().len(),
    )
}

// ----- timers ------------------------------------------------------------------------------------

async fn tick_task(
    tx: mpsc::Sender<Event>,
    tick_ms: u64,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let mut iv = tokio::time::interval(Duration::from_millis(tick_ms.max(1)));
    iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = iv.tick() => {
                let mut b = [0u8; 8];
                if getrandom::fill(&mut b).is_err() {
                    b = [7; 8];
                }
                if tx.try_send(Event::Tick(u64::from_le_bytes(b))).is_err() && tx.is_closed() {
                    return;
                }
            }
            _ = stop.changed() => return,
        }
    }
}

// ----- clients -----------------------------------------------------------------------------------

async fn client_listener_task(
    l: TcpListener,
    shared: Arc<Shared>,
    max: usize,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let slots = Arc::new(Semaphore::new(max));
    loop {
        let (stream, _) = tokio::select! {
            r = l.accept() => match r { Ok(x) => x, Err(_) => { tokio::time::sleep(Duration::from_millis(50)).await; continue; } },
            _ = stop.changed() => return,
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            drop(stream);
            continue;
        };
        let shared = shared.clone();
        let mut stop = stop.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = client_conn(stream, shared) => {}
                _ = stop.changed() => {}
            }
            drop(permit);
        });
    }
}

enum Pending {
    Ready(Vec<u8>),
    Kv(oneshot::Receiver<Reply>),
    Info(oneshot::Receiver<String>),
    Quit,
}

async fn client_conn(stream: TcpStream, shared: Arc<Shared>) {
    let _ = stream.set_nodelay(true);
    let (mut rd, wr) = stream.into_split();
    let mut wr = BufWriter::with_capacity(32 * 1024, wr);
    let mut buf = BytesMut::with_capacity(16 * 1024);
    // A round holds only writes or only reads. When the pipeline switches from one to the other the
    // command waits for the next round, so pipelined commands see each other's effects in order,
    // as they do in Redis.
    let mut carry: Option<Vec<Bytes>> = None;
    loop {
        let mut pending: Vec<Pending> = Vec::new();
        let mut round_is_write: Option<bool> = None;
        let mut fatal: Option<resp::ProtocolError> = None;
        let mut need_more = false;
        while pending.len() < 256 {
            let args = match carry.take() {
                Some(a) => a,
                None => match resp::parse_command(&mut buf, &shared.limits) {
                    Ok(Some(args)) => args,
                    Ok(None) => {
                        need_more = true;
                        break;
                    }
                    Err(e) => {
                        fatal = Some(e);
                        break;
                    }
                },
            };
            if args.is_empty() {
                continue;
            }
            let action = commands::interpret(&args);
            let is_write = match action {
                Action::Write(_) => Some(true),
                Action::Read(_) => Some(false),
                _ => None,
            };
            if is_write.is_some() && round_is_write.is_some() && is_write != round_is_write {
                carry = Some(args);
                break;
            }
            round_is_write = round_is_write.or(is_write);
            pending.push(submit(&shared, action).await);
        }
        let mut close = false;
        let mut out = Vec::new();
        for p in pending {
            match p {
                Pending::Ready(b) => out.extend_from_slice(&b),
                Pending::Kv(rx) => match timeout(shared.request_timeout, rx).await {
                    Ok(Ok(reply)) => render(&mut out, &reply, &shared.nodes),
                    Ok(Err(_)) => resp::error(
                        &mut out,
                        "UNKNOWN the node is shutting down; the command may or may not have been applied",
                    ),
                    Err(_) => resp::error(
                        &mut out,
                        "UNKNOWN timed out waiting for the cluster; the command may or may not have been applied",
                    ),
                },
                Pending::Info(rx) => match timeout(shared.request_timeout, rx).await {
                    Ok(Ok(text)) => resp::bulk(&mut out, text.as_bytes()),
                    _ => resp::error(&mut out, "ERR node unavailable"),
                },
                Pending::Quit => {
                    resp::simple(&mut out, "OK");
                    close = true;
                    break;
                }
            }
        }
        if let Some(e) = fatal {
            resp::error(&mut out, &format!("ERR {e}"));
            close = true;
        }
        if !out.is_empty() && (wr.write_all(&out).await.is_err() || wr.flush().await.is_err()) {
            return;
        }
        if close {
            return;
        }
        if !need_more {
            continue;
        }
        let partial = !buf.is_empty();
        let read = rd.read_buf(&mut buf);
        let n = if partial {
            match timeout(shared.request_timeout, read).await {
                Ok(r) => r,
                Err(_) => return,
            }
        } else {
            read.await
        };
        match n {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

async fn submit(shared: &Shared, action: Action) -> Pending {
    match action {
        Action::Local(b) => Pending::Ready(b),
        Action::Quit => Pending::Quit,
        Action::Write(cmd) => {
            let (tx, rx) = oneshot::channel();
            match shared
                .tx
                .send(Event::Write(cmd.encode().to_vec(), tx))
                .await
            {
                Ok(()) => Pending::Kv(rx),
                Err(_) => Pending::Ready(err_bytes("ERR node is shutting down")),
            }
        }
        Action::Read(q) => {
            let (tx, rx) = oneshot::channel();
            match shared.tx.send(Event::Read(q.encode().to_vec(), tx)).await {
                Ok(()) => Pending::Kv(rx),
                Err(_) => Pending::Ready(err_bytes("ERR node is shutting down")),
            }
        }
        Action::Info => {
            let (tx, rx) = oneshot::channel();
            match shared.tx.send(Event::Info(tx)).await {
                Ok(()) => Pending::Info(rx),
                Err(_) => Pending::Ready(err_bytes("ERR node is shutting down")),
            }
        }
    }
}

fn err_bytes(msg: &str) -> Vec<u8> {
    let mut o = Vec::new();
    resp::error(&mut o, msg);
    o
}

fn render(out: &mut Vec<u8>, reply: &Reply, nodes: &[NodeAddr]) {
    match reply {
        Reply::Ok(bytes) => match KvReply::decode(bytes) {
            Ok(r) => commands::write_reply(out, &r),
            Err(_) => resp::error(out, "ERR internal error: undecodable reply"),
        },
        Reply::NotLeader(Some(id)) => match nodes.iter().find(|n| n.id == *id) {
            Some(n) => resp::error(out, &format!("MOVED 0 {}", n.client)),
            None => resp::error(out, "TRYAGAIN no leader elected yet"),
        },
        Reply::NotLeader(None) => resp::error(out, "TRYAGAIN no leader elected yet"),
        Reply::Unknown => resp::error(
            out,
            "UNKNOWN leadership changed while the command was in flight; it may or may not have been applied",
        ),
        Reply::Busy => resp::error(out, "BUSY too many requests in flight"),
        Reply::Invalid => resp::error(out, "ERR invalid request"),
    }
}

// ----- peers -------------------------------------------------------------------------------------

/// Pauses between attempts to reach a peer. The longest one bounds how long a node that comes back
/// waits before the leader finds it, so it stays below an election timeout.
const FIRST_RETRY: Duration = Duration::from_millis(50);
const LAST_RETRY: Duration = Duration::from_millis(250);

async fn outbound_task(
    target: NodeAddr,
    me: NodeId,
    key: Vec<u8>,
    mut rx: mpsc::Receiver<Message>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let mut backoff = FIRST_RETRY;
    loop {
        if *stop.borrow() {
            return;
        }
        let conn = async {
            let mut s = timeout(Duration::from_secs(2), TcpStream::connect(target.peer))
                .await
                .map_err(|_| io::ErrorKind::TimedOut)??;
            s.set_nodelay(true)?;
            let sess = timeout(
                Duration::from_secs(5),
                peer::connect(&mut s, &key, me, target.id),
            )
            .await
            .map_err(|_| io::ErrorKind::TimedOut)??;
            Ok::<_, io::Error>((s, sess))
        };
        let (stream, mut sess) = match conn.await {
            Ok(x) => x,
            Err(_) => {
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = stop.changed() => return,
                }
                backoff = (backoff * 2).min(LAST_RETRY);
                continue;
            }
        };
        backoff = FIRST_RETRY;
        // Messages queued while the peer was unreachable are stale; Raft will resend what matters.
        while rx.try_recv().is_ok() {}
        let mut w = BufWriter::with_capacity(64 * 1024, stream);
        let mut wire = Vec::new();
        'conn: loop {
            let first = tokio::select! {
                m = rx.recv() => match m { Some(m) => m, None => return },
                _ = stop.changed() => return,
            };
            wire.clear();
            let mut next = Some(first);
            let mut n = 0;
            while let Some(m) = next.take() {
                if peer::seal(&mut sess, &encode_message(&m), &mut wire).is_err() {
                    break 'conn;
                }
                n += 1;
                if n < 512 && wire.len() < 1 << 20 {
                    next = rx.try_recv().ok();
                }
            }
            if timeout(Duration::from_secs(5), async {
                w.write_all(&wire).await?;
                w.flush().await
            })
            .await
            .map_or(true, |r| r.is_err())
            {
                break 'conn;
            }
        }
    }
}

async fn peer_listener_task(
    l: TcpListener,
    shared: Arc<Shared>,
    me: NodeId,
    key: Vec<u8>,
    nodes: Vec<NodeAddr>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let key = Arc::new(key);
    let ids: Arc<Vec<NodeId>> = Arc::new(nodes.iter().map(|n| n.id).collect());
    let slots = Arc::new(Semaphore::new(nodes.len() * 4 + 4));
    loop {
        let (mut stream, _) = tokio::select! {
            r = l.accept() => match r { Ok(x) => x, Err(_) => { tokio::time::sleep(Duration::from_millis(50)).await; continue; } },
            _ = stop.changed() => return,
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let (tx, key, ids) = (shared.tx.clone(), key.clone(), ids.clone());
        let mut stop = stop.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = stream.set_nodelay(true);
            let hs = timeout(
                Duration::from_secs(5),
                peer::accept(&mut stream, &key, me, |id| ids.contains(&id)),
            )
            .await;
            let Ok(Ok((from, mut sess))) = hs else {
                return;
            };
            loop {
                let frame = tokio::select! {
                    f = timeout(Duration::from_secs(30), peer::read_frame(&mut stream, &mut sess)) => f,
                    _ = stop.changed() => return,
                };
                let Ok(Ok(payload)) = frame else {
                    return;
                };
                let Ok(m) = decode_message(Bytes::from(payload)) else {
                    return;
                };
                if m.from != from || m.to != me {
                    return;
                }
                if tx.send(Event::Peer(m)).await.is_err() {
                    return;
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closing_frees_the_directory_while_a_copy_of_the_lock_is_open() {
        let dir = std::env::temp_dir().join(format!("castor-lock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let lock = lock_data_dir(&dir).unwrap();
        // What a program being started by another thread holds for a moment.
        let copy = lock.0.try_clone().unwrap();
        assert!(lock_data_dir(&dir).is_err(), "one user at a time");
        drop(lock);
        let again = lock_data_dir(&dir);
        drop(copy);
        std::fs::remove_dir_all(&dir).unwrap();
        again.unwrap();
    }
}
