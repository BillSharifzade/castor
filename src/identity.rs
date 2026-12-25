//! Which node, in which cluster, a data directory belongs to.
//!
//! A node that votes must never forget a vote, and two nodes must never share a log. Starting
//! node 2 on node 1's directory, or on a directory written by a cluster with different members,
//! can make a node vote twice in one term. The first start records the node id and the member
//! ids; every later start must match them.

use std::io;

use crate::fs::Fs;
use crate::raft::NodeId;
use crate::wal::{SNAP, WAL};

const IDENTITY: &str = "identity";
const MAGIC: &str = "castor-data 1";

fn render(id: NodeId, members: &[NodeId]) -> String {
    let mut sorted = members.to_vec();
    sorted.sort_unstable();
    let list: Vec<String> = sorted.iter().map(u64::to_string).collect();
    format!("{MAGIC}\nnode {id}\nmembers {}\n", list.join(","))
}

fn refuse(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// Record the identity on the first start; on later starts refuse a mismatch.
pub(crate) fn check<F: Fs>(fs: &mut F, id: NodeId, members: &[NodeId]) -> io::Result<()> {
    let want = render(id, members);
    match fs.read(IDENTITY)? {
        Some(raw) => {
            if raw == want.as_bytes() {
                return Ok(());
            }
            let found = String::from_utf8_lossy(&raw);
            let describe = |t: &str| {
                let mut node = "?";
                let mut members = "?";
                for line in t.lines() {
                    if let Some(v) = line.strip_prefix("node ") {
                        node = v;
                    } else if let Some(v) = line.strip_prefix("members ") {
                        members = v;
                    }
                }
                format!("node {node} of cluster [{members}]")
            };
            Err(refuse(format!(
                "this data directory belongs to {}, but this process is {}; refusing to start",
                describe(&found),
                describe(&want)
            )))
        }
        None => {
            let has_log = fs.read(WAL)?.is_some_and(|w| !w.is_empty()) || fs.read(SNAP)?.is_some();
            if has_log {
                return Err(refuse(format!(
                    "this data directory holds a log but no `{IDENTITY}` record, so it cannot be \
                     checked against node {id}; refusing to start"
                )));
            }
            fs.write_atomic(IDENTITY, want.as_bytes())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[derive(Default)]
    struct Mem(HashMap<String, Vec<u8>>);

    impl Fs for Mem {
        fn read(&mut self, name: &str) -> io::Result<Option<Vec<u8>>> {
            Ok(self.0.get(name).cloned())
        }
        fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
            self.0
                .entry(name.to_owned())
                .or_default()
                .extend_from_slice(data);
            Ok(())
        }
        fn sync(&mut self, _: &str) -> io::Result<()> {
            Ok(())
        }
        fn truncate(&mut self, _: &str, _: u64) -> io::Result<()> {
            Ok(())
        }
        fn write_atomic(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
            self.0.insert(name.to_owned(), data.to_vec());
            Ok(())
        }
    }

    #[test]
    fn the_first_start_records_and_later_starts_must_match() {
        let mut fs = Mem::default();
        check(&mut fs, 2, &[1, 2, 3]).unwrap();
        check(&mut fs, 2, &[3, 2, 1]).unwrap();
        let wrong_node = check(&mut fs, 1, &[1, 2, 3]).unwrap_err().to_string();
        assert!(wrong_node.contains("node 2 of cluster [1,2,3]") && wrong_node.contains("node 1"));
        assert!(check(&mut fs, 2, &[1, 2, 3, 4]).is_err());
        assert!(check(&mut fs, 2, &[1, 2]).is_err());
    }

    #[test]
    fn a_log_without_an_identity_is_refused() {
        let mut fs = Mem::default();
        fs.append(WAL, b"x").unwrap();
        assert!(check(&mut fs, 1, &[1]).is_err());
        let mut fs = Mem::default();
        fs.write_atomic(SNAP, b"x").unwrap();
        assert!(check(&mut fs, 1, &[1]).is_err());
    }

    #[test]
    fn a_garbled_identity_is_refused() {
        let mut fs = Mem::default();
        fs.write_atomic(IDENTITY, b"\xff\xfe").unwrap();
        assert!(check(&mut fs, 1, &[1]).is_err());
    }
}
