//! Authenticated framing for the connections between nodes.
//!
//! Every node holds the same secret key. A connection starts with a three-message
//! handshake in which both sides prove, with HMAC-SHA-256 over fresh nonces and both node
//! ids, that they know the key. Afterwards every frame carries an HMAC tag over a per-connection
//! session key, a sequence number and the payload.
//!
//! What this gives: only holders of the key can inject messages; messages cannot be
//! modified, replayed, reordered, dropped silently or moved to another connection.
//! What it does not give: confidentiality (frames are plaintext), protection from a
//! node that holds the key, or any defence for the client port.

use std::io;

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::raft::NodeId;

type HmacSha256 = Hmac<Sha256>;

/// Largest frame accepted, which bounds the size of a snapshot.
pub const MAX_FRAME: usize = 64 * 1024 * 1024;
/// Shortest shared key accepted.
pub const MIN_KEY_LEN: usize = 16;

const MAGIC: &[u8; 5] = b"CSTR\x01";
const NONCE: usize = 16;
const TAG: usize = 32;

fn bad(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn mac(key: &[u8]) -> io::Result<HmacSha256> {
    HmacSha256::new_from_slice(key).map_err(|_| bad("bad key"))
}

fn transcript(
    label: &[u8],
    key: &[u8],
    initiator: NodeId,
    responder: NodeId,
    nc: &[u8],
    ns: &[u8],
) -> io::Result<HmacSha256> {
    let mut m = mac(key)?;
    m.update(label);
    m.update(&initiator.to_le_bytes());
    m.update(&responder.to_le_bytes());
    m.update(nc);
    m.update(ns);
    Ok(m)
}

/// Per-connection frame protection, one direction.
#[derive(Debug)]
pub struct Session {
    key: [u8; 32],
    seq: u64,
}

impl Session {
    fn tag(&self, len: u32, payload: &[u8]) -> io::Result<HmacSha256> {
        let mut m = mac(&self.key)?;
        m.update(&self.seq.to_le_bytes());
        m.update(&len.to_le_bytes());
        m.update(payload);
        Ok(m)
    }
}

fn session(
    key: &[u8],
    initiator: NodeId,
    responder: NodeId,
    nc: &[u8],
    ns: &[u8],
) -> io::Result<Session> {
    let out = transcript(b"castor-session", key, initiator, responder, nc, ns)?
        .finalize()
        .into_bytes();
    let mut k = [0u8; 32];
    k.copy_from_slice(&out);
    Ok(Session { key: k, seq: 0 })
}

fn nonce() -> io::Result<[u8; NONCE]> {
    let mut n = [0u8; NONCE];
    getrandom::fill(&mut n).map_err(|_| io::Error::other("no system randomness"))?;
    Ok(n)
}

/// Dial side. Returns the session used to *send* frames. `expect` is the node being dialled.
pub async fn connect<S>(s: &mut S, key: &[u8], me: NodeId, expect: NodeId) -> io::Result<Session>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let nc = nonce()?;
    let mut hello = Vec::with_capacity(MAGIC.len() + 8 + NONCE);
    hello.extend_from_slice(MAGIC);
    hello.extend_from_slice(&me.to_le_bytes());
    hello.extend_from_slice(&nc);
    s.write_all(&hello).await?;
    s.flush().await?;

    let mut reply = [0u8; 8 + NONCE + TAG];
    s.read_exact(&mut reply).await?;
    let (id_b, rest) = reply.split_at(8);
    let (ns, tag_s) = rest.split_at(NONCE);
    let mut id = [0u8; 8];
    id.copy_from_slice(id_b);
    if u64::from_le_bytes(id) != expect {
        return Err(bad("peer is not the node that was dialled"));
    }
    transcript(b"castor-s", key, me, expect, &nc, ns)?
        .verify_slice(tag_s)
        .map_err(|_| bad("peer failed authentication"))?;
    let tag_c = transcript(b"castor-c", key, me, expect, &nc, ns)?
        .finalize()
        .into_bytes();
    s.write_all(&tag_c).await?;
    s.flush().await?;
    session(key, me, expect, &nc, ns)
}

/// Accept side. `known` says whether a node id belongs to the cluster. Returns the dialler's id
/// and the session used to *receive* frames.
pub async fn accept<S>(
    s: &mut S,
    key: &[u8],
    me: NodeId,
    known: impl Fn(NodeId) -> bool,
) -> io::Result<(NodeId, Session)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut hello = [0u8; MAGIC.len() + 8 + NONCE];
    s.read_exact(&mut hello).await?;
    let (magic, rest) = hello.split_at(MAGIC.len());
    if magic != MAGIC {
        return Err(bad("not a castor peer"));
    }
    let (id_b, nc) = rest.split_at(8);
    let mut id = [0u8; 8];
    id.copy_from_slice(id_b);
    let peer = u64::from_le_bytes(id);
    if peer == me || !known(peer) {
        return Err(bad("unknown node id"));
    }
    let ns = nonce()?;
    let tag_s = transcript(b"castor-s", key, peer, me, nc, &ns)?
        .finalize()
        .into_bytes();
    let mut reply = Vec::with_capacity(8 + NONCE + TAG);
    reply.extend_from_slice(&me.to_le_bytes());
    reply.extend_from_slice(&ns);
    reply.extend_from_slice(&tag_s);
    s.write_all(&reply).await?;
    s.flush().await?;

    let mut tag_c = [0u8; TAG];
    s.read_exact(&mut tag_c).await?;
    transcript(b"castor-c", key, peer, me, nc, &ns)?
        .verify_slice(&tag_c)
        .map_err(|_| bad("peer failed authentication"))?;
    Ok((peer, session(key, peer, me, nc, &ns)?))
}

/// Append one authenticated frame to `out`.
pub fn seal(sess: &mut Session, payload: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
    let len = u32::try_from(payload.len()).map_err(|_| bad("frame too large"))?;
    if payload.len() > MAX_FRAME {
        return Err(bad("frame too large"));
    }
    let tag = sess.tag(len, payload)?.finalize().into_bytes();
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(payload);
    out.extend_from_slice(&tag);
    sess.seq += 1;
    Ok(())
}

/// Read and verify one frame.
pub async fn read_frame<R: AsyncRead + Unpin>(
    r: &mut R,
    sess: &mut Session,
) -> io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    r.read_exact(&mut len).await?;
    let n = u32::from_le_bytes(len);
    if n as usize > MAX_FRAME {
        return Err(bad("frame too large"));
    }
    let mut payload = vec![0u8; n as usize];
    r.read_exact(&mut payload).await?;
    let mut tag = [0u8; TAG];
    r.read_exact(&mut tag).await?;
    sess.tag(n, &payload)?
        .verify_slice(&tag)
        .map_err(|_| bad("frame authentication failed"))?;
    sess.seq += 1;
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use tokio::io::{DuplexStream, duplex};

    use super::*;

    const KEY: &[u8] = b"0123456789abcdef-test-key";

    type Dialled = (io::Result<Session>, Option<DuplexStream>);
    type Accepted = (io::Result<(NodeId, Session)>, Option<DuplexStream>);

    /// Run both ends of a handshake. A side that fails drops its end, as a real server would close the socket.
    async fn handshake(
        dialler: NodeId,
        expect: NodeId,
        key_a: &[u8],
        key_b: &[u8],
        known: &[NodeId],
    ) -> (Dialled, Accepted) {
        let (a, b) = duplex(64 * 1024);
        let dial = async move {
            let mut a = a;
            let r = connect(&mut a, key_a, dialler, expect).await;
            let keep = r.is_ok().then_some(a);
            (r, keep)
        };
        let accept_side = async move {
            let mut b = b;
            let r = accept(&mut b, key_b, 2, |id| known.contains(&id)).await;
            let keep = r.is_ok().then_some(b);
            (r, keep)
        };
        tokio::join!(dial, accept_side)
    }

    async fn good_pair() -> (Session, Session, DuplexStream, DuplexStream) {
        let ((ra, a), (rb, b)) = handshake(1, 2, KEY, KEY, &[1, 3]).await;
        let (_, rx) = rb.unwrap();
        (ra.unwrap(), rx, a.unwrap(), b.unwrap())
    }

    #[tokio::test]
    async fn handshake_and_frames() {
        let ((ra, a), (rb, b)) = handshake(1, 2, KEY, KEY, &[1, 3]).await;
        let (mut tx, (who, mut rx)) = (ra.unwrap(), rb.unwrap());
        assert_eq!(who, 1);
        let (mut a, mut b) = (a.unwrap(), b.unwrap());
        let mut wire = Vec::new();
        seal(&mut tx, b"one", &mut wire).unwrap();
        seal(&mut tx, b"two", &mut wire).unwrap();
        a.write_all(&wire).await.unwrap();
        assert_eq!(read_frame(&mut b, &mut rx).await.unwrap(), b"one");
        assert_eq!(read_frame(&mut b, &mut rx).await.unwrap(), b"two");
    }

    #[tokio::test]
    async fn wrong_key_fails_on_both_sides() {
        let ((ra, _), (rb, _)) = handshake(1, 2, KEY, b"another-16-byte-key!!", &[1]).await;
        assert!(ra.is_err() && rb.is_err());
    }

    #[tokio::test]
    async fn unknown_node_id_is_refused() {
        let ((_, _), (rb, _)) = handshake(9, 2, KEY, KEY, &[1]).await;
        assert!(rb.is_err());
    }

    #[tokio::test]
    async fn dialling_the_wrong_node_is_refused() {
        let ((ra, _), _) = handshake(1, 3, KEY, KEY, &[1]).await;
        assert!(ra.is_err());
    }

    #[tokio::test]
    async fn swapped_frames_are_detected() {
        let (mut tx, mut rx, mut a, mut b) = good_pair().await;
        let mut f1 = Vec::new();
        seal(&mut tx, b"first", &mut f1).unwrap();
        let mut f2 = Vec::new();
        seal(&mut tx, b"second", &mut f2).unwrap();
        a.write_all(&f2).await.unwrap();
        assert!(read_frame(&mut b, &mut rx).await.is_err());
    }

    #[tokio::test]
    async fn a_modified_frame_is_detected() {
        let (mut tx, mut rx, mut a, mut b) = good_pair().await;
        let mut f = Vec::new();
        seal(&mut tx, b"payload", &mut f).unwrap();
        f[5] ^= 1;
        a.write_all(&f).await.unwrap();
        assert!(read_frame(&mut b, &mut rx).await.is_err());
    }

    #[tokio::test]
    async fn a_frame_from_another_connection_is_detected() {
        let (mut old_tx, _, _a1, _b1) = good_pair().await;
        let mut recorded = Vec::new();
        seal(&mut old_tx, b"recorded earlier", &mut recorded).unwrap();
        let (_, mut rx, mut a, mut b) = good_pair().await;
        a.write_all(&recorded).await.unwrap();
        assert!(read_frame(&mut b, &mut rx).await.is_err());
    }

    #[tokio::test]
    async fn oversized_length_prefix_is_refused_before_allocating() {
        let (_tx, mut rx, mut a, mut b) = good_pair().await;
        a.write_all(&u32::MAX.to_le_bytes()).await.unwrap();
        assert!(read_frame(&mut b, &mut rx).await.is_err());
    }

    #[tokio::test]
    async fn garbage_instead_of_a_handshake_is_refused() {
        let (mut a, mut b) = duplex(4096);
        a.write_all(&[0x55; 64]).await.unwrap();
        assert!(accept(&mut b, KEY, 2, |_| true).await.is_err());
    }
}
