//! `castor serve` and `castor keygen`.

use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::ExitCode;

use castor::peer::MIN_KEY_LEN;
use castor::server::{self, NodeAddr, ServerConfig};

use super::args::Args;

/// Accepted values of `--election-ms`.
const ELECTION_MS: std::ops::RangeInclusive<u64> = 100..=60_000;

fn parse_node(spec: &str) -> Result<NodeAddr, String> {
    let bad = || {
        format!(
            "`--node {spec}` must look like ID=CLIENT_ADDR,PEER_ADDR, for example 1=127.0.0.1:7001,127.0.0.1:9001"
        )
    };
    let (id, addrs) = spec.split_once('=').ok_or_else(bad)?;
    let (client, peer) = addrs.split_once(',').ok_or_else(bad)?;
    let id: u64 = id.parse().map_err(|_| bad())?;
    if id == 0 {
        return Err("node ids start at 1".into());
    }
    Ok(NodeAddr {
        id,
        client: client.parse::<SocketAddr>().map_err(|_| bad())?,
        peer: peer.parse::<SocketAddr>().map_err(|_| bad())?,
    })
}

pub(crate) fn serve(args: &[String]) -> Result<ExitCode, String> {
    let a = Args::parse(args, &[])?;
    a.only(&[
        "id",
        "node",
        "data-dir",
        "key-file",
        "snapshot-every",
        "election-ms",
    ])?;
    let id = a.number("id")?.ok_or("`--id` is required")?;
    let nodes = a
        .all("node")
        .iter()
        .map(|s| parse_node(s))
        .collect::<Result<Vec<_>, _>>()?;
    if nodes.is_empty() {
        return Err("at least one `--node` is required".into());
    }
    let mut ids: Vec<u64> = nodes.iter().map(|n| n.id).collect();
    ids.sort_unstable();
    ids.dedup();
    if ids.len() != nodes.len() {
        return Err("duplicate node id in `--node`".into());
    }
    let data_dir = PathBuf::from(a.one("data-dir").ok_or("`--data-dir` is required")?);
    let key_path = a
        .one("key-file")
        .ok_or("`--key-file` is required; make one with `castor keygen --out FILE`")?;
    let raw = std::fs::read(key_path).map_err(|e| format!("cannot read {key_path}: {e}"))?;
    let text = String::from_utf8(raw).map_err(|_| {
        format!("{key_path} is not valid text; use a key made by `castor keygen --out FILE`")
    })?;
    let key = text.trim().as_bytes().to_vec();
    if key.len() < MIN_KEY_LEN {
        return Err(format!(
            "the key in {key_path} is shorter than {MIN_KEY_LEN} bytes"
        ));
    }
    if let Ok(meta) = std::fs::metadata(key_path)
        && meta.permissions().mode() & 0o077 != 0
    {
        eprintln!("castor: warning: {key_path} is readable by other users");
    }
    let mut cfg = ServerConfig::new(id, nodes, data_dir, key);
    if let Some(n) = a.number("snapshot-every")? {
        cfg.snapshot_threshold = n.max(1);
    }
    if let Some(ms) = a.number("election-ms")? {
        if !ELECTION_MS.contains(&ms) {
            return Err(format!(
                "`--election-ms` must be from {} to {}",
                ELECTION_MS.start(),
                ELECTION_MS.end()
            ));
        }
        cfg.election_ticks = ms / cfg.tick_ms;
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    rt.block_on(async {
        let handle = server::start(cfg)
            .await
            .map_err(|e| format!("cannot start: {e}"))?;
        wait_for_signal().await;
        eprintln!("castor: shutting down");
        handle.shutdown().await;
        Ok(ExitCode::SUCCESS)
    })
}

async fn wait_for_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    match signal(SignalKind::terminate()) {
        Ok(mut term) => {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
        }
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

pub(crate) fn keygen(args: &[String]) -> Result<ExitCode, String> {
    let a = Args::parse(args, &[])?;
    a.only(&["out"])?;
    let out = a.one("out").ok_or("`--out FILE` is required")?;
    let mut raw = [0u8; 32];
    getrandom::fill(&mut raw).map_err(|e| format!("no system randomness: {e}"))?;
    let hex: String = raw.iter().map(|b| format!("{b:02x}")).collect();
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode_600()
        .open(out)
        .map_err(|e| format!("cannot create {out}: {e}"))?;
    std::io::Write::write_all(&mut f, hex.as_bytes()).map_err(|e| e.to_string())?;
    eprintln!("wrote a 256-bit key to {out}");
    Ok(ExitCode::SUCCESS)
}

trait Mode600 {
    fn mode_600(&mut self) -> &mut Self;
}

impl Mode600 for std::fs::OpenOptions {
    fn mode_600(&mut self) -> &mut Self {
        std::os::unix::fs::OpenOptionsExt::mode(self, 0o600)
    }
}
