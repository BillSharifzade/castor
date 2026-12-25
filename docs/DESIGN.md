# Design

This document describes how Castor is put together and why. The README has the measurements.

## Layers

```
 RESP clients                       peers
      |                               |
  commands.rs  resp.rs           peer.rs  codec.rs        parsing, authentication
      |                               |
      +------------ server.rs --------+                   tokio: sockets, timers, one thread for the node
                       |
                    node.rs                               driver: log, state machine, client bookkeeping
                    /     \
              raft/        wal.rs + fs.rs                 pure protocol  |  durable storage
                |
              sm.rs  (StateMachine)  <-  kv.rs            what is replicated
```

The simulator (`sim/`) replaces everything above `node.rs` with a simulated network, disk and clock and
runs the real `Node`, `Raft` and `Wal` code. Nothing below `server.rs` is rewritten for tests.

## The Raft core is a pure function of its inputs

`Raft` has no I/O, reads no clock and draws no random numbers. Its inputs are `tick(entropy)`, `step(message)`,
`propose(bytes)`, `read_index(id)` and `compact(index, snapshot)`. Its output is a `Ready`: a new term/vote to
persist, log operations to persist, messages to send, entries to apply, and answered reads. The driver must
make the first two durable before it sends the third. This is the same contract as etcd's `raft` library and
it is what makes deterministic simulation possible: given the same inputs the same outputs appear.

Time is counted in ticks. The only randomness Raft needs is a fresh election timeout after every reset, and the
caller supplies it as the `entropy` argument of the next `tick`. Iteration order is fixed (`BTreeMap`), so
outputs do not depend on hash seeds.

### What is implemented

* **Elections with pre-vote.** A node whose election timer fires first asks whether it *would* win, without
  changing its term. Only after a quorum says yes does it increment the term and run a real election. A node
  that was partitioned therefore returns without disturbing a healthy leader. Voters refuse a pre-vote while they
  have heard from a leader within the minimum election timeout (leader stickiness), and a leader refuses
  always.
* **Check-quorum.** A leader that has not heard from a quorum for an election timeout steps down.
* **Replication** with a probe/replicate flow per follower, optimistic pipelining once a follower is matched,
  and conflict hints so a rejected append skips a whole run of conflicting entries.
* **Commit rule.** A leader counts replicas only for entries of its own term. A new leader appends a no-op so
  earlier entries are committed with it.
* **Snapshots and compaction.** The driver snapshots the state machine and calls `compact`. A follower that has
  fallen behind the compacted prefix receives the whole snapshot in one message, retried at most every five
  heartbeats.
* **ReadIndex.** A read records the commit index, bumps a counter `seq`, and broadcasts a heartbeat that carries
  it. Followers echo `seq` in their answer. When a quorum has echoed a value at least as large, the leader was
  still the leader after the read was requested, and the read may be served once the state machine has applied
  the recorded index. A leader that has not yet committed an entry of its own term defers reads until it has.
  Concurrent reads share one round.

### What is not implemented

Membership changes (the voter set is fixed at start), learners, leadership transfer, and chunked snapshot
transfer (a snapshot travels in one frame, at most 64 MiB).

## The driver

`Node` owns a `Raft`, a state machine, and a `Wal`. Callers submit work (`tick`, `recv`, `write`, `read`) and
then call `flush`. Everything submitted since the last flush is one group: Raft produces `Ready`s until it is
quiet, the driver appends all records to the log in one `write`, issues one `fsync`, and only then releases the
messages and client replies. On the server, the node thread drains its channel before each flush, so the
number of writes covered by one `fsync` grows by itself with load and there is no timer-based batching.

A client write is registered under the log index and term that `propose` returned. When that entry is
applied the reply is released; if the entry applied at that index has a different term, or the node stops being
leader first, the client gets an *unknown outcome* answer, because the write may still be committed by a new
leader. A request is answered "not leader" only if it was never proposed, so that answer always means the
command did not run.

Reads that arrive before a flush are sent to Raft as one `read_index` request. The answers are served after
the state machine has applied the confirmed index, from the state machine as it is at that moment.

## Storage

The log is one append-only file of records:

```
len:u32le | crc32c:u32le | kind:u8 | payload       (len covers kind and payload)
```

The checksum covers the length too. Kinds are hard state (term and vote), entry, and truncate-from. Truncating a
conflicting suffix is a record rather than a file operation, so every write is an append and a torn write can
only damage the end of the file. Recovery reads records until the first that is short, has an impossible length,
fails its checksum or does not parse, cuts the file there and continues. A zero-filled block cannot be mistaken
for a record because a length of zero is invalid.

Compaction writes the snapshot file (temporary file, `fsync`, rename, directory `fsync`) and then replaces the
log in the same way with one that holds the hard state and the entries after the snapshot. If the process dies
between the two, recovery finds a snapshot that is ahead of the log and skips the entries it already covers.

**Corruption in the middle of the log is treated like a torn tail**: the log is cut at the first bad record.
That is safe for crashes, because only unsynced bytes can be damaged, but a bit flip in old, synced data would
silently shorten the log. A production system should refuse to start in that case. Castor does not yet
distinguish the two.

## Peer authentication

Nodes share one secret key. A connection opens with a handshake: the dialler sends its id and a random nonce;
the listener answers with its id, its own nonce and an HMAC-SHA-256 tag over a label, both ids and both nonces;
the dialler checks it and sends the matching tag with a different label. Each frame afterwards is
`len | payload | HMAC(session key, sequence number | len | payload)` with a session key derived from the
transcript. That binds every frame to one connection and one position in it.

This protects against anyone without the key injecting, altering, replaying or reordering messages. It does not
provide confidentiality, forward secrecy or per-node identity: every node holds the same key, so a compromised
node can speak as any other. The RESP port has no authentication at all. There has been no independent
audit.

## Redirects

Only the leader serves clients. A follower answers every data command with `-MOVED 0 host:port` naming the
leader's client address (or `-TRYAGAIN` if it does not know one). `redis-cli -c` follows this; most client
libraries do not and must be pointed at the leader. Forwarding through the follower would let any client talk
to any node, but it would put a second network hop and a second failure mode on every write, and the client
would learn the outcome of a write later and less reliably. Redirecting keeps the answer to "did my write
happen" as simple as it can be.

## The simulator

One seed fixes everything. `SimConfig::from_seed` chooses the shape (3 or 5 nodes, latencies, loss and
duplication rates, election timing, batch sizes, snapshot threshold) and a `splitmix64` stream drives every
random choice. Virtual time is a priority queue of events; nothing reads a clock or a thread scheduler.

**Network.** Each message is encoded with the real codec and scheduled with a random latency, possibly dropped,
possibly delivered twice, occasionally held back for up to ten times the maximum latency. Partitions are
group-based (the leader alone, one random node, a random bisection) or cut single directed links, and drop
messages in flight as well as new ones.

**Disk.** `SimFs` keeps for each file the bytes that have been synced and the bytes that have not. A crash
keeps the synced bytes plus a random part of the unsynced ones: nothing, a prefix, a prefix ending in garbage, or
a random subset of 512-byte blocks with the rest reading as zeros. The nemesis can also arm a power cut that
fires inside the next one to four file operations of a node, so a crash lands in the middle of a flush, between
the append and the `fsync`, or between the snapshot file and the log rewrite. Writing a file atomically either
leaves the old file or the new one.

**Faults.** The nemesis starts and heals partitions, crashes random nodes or the leader, cuts the power
to every node or to a random majority at once, and arms a crash that fires right after a node grants a vote.
Restarts come back after a few milliseconds or up to a second.

**Clients.** Several clients send single-key operations (`GET`, `SET`, `SET NX`, `INCRBY`, `DEL`) over a few hot
keys to random nodes, following redirects, with a timeout after which the outcome is unknown.

**Judging a run.** Three independent checks:

1. *Live invariants*, after every event: at most one leader per term; no two nodes ever apply different entries
   at the same log index.
2. *At the end*, after faults stop and eight virtual seconds of healing: every node is up with the same applied
   index and byte-identical state, and at least one write was acknowledged after the heal.
3. *Linearizability of the clients' history*, with `lin.rs`.

A violation stops the run and is reported with the seed. `castor sim --seed N` replays it and draws it.

### The checker

`lin.rs` implements the Wing and Gong search with Lowe's memoisation, partitioned by key. A history entry has
an invocation time, and a response time and result if one arrived. An operation without a response is treated
as concurrent with everything after its invocation and may take effect at any point, or never. Operations
refused by a non-leader are dropped (they did not run), and timed-out reads are dropped (they have no effect).
Memory is bounded by a cache limit (entries and bytes) and the search by a step budget; running out of either reports *unknown*,
never *linearizable*, and the soak run counts such seeds.

The checker is tested on histories known to be linearizable, histories known not to be (stale reads,
reads going back in time, two successful compare-and-swaps, readers that disagree about the order of two
writes), generated histories from a real register, and mutations of those.

### Injected defects

Behind the `bugs` feature are five deliberate defects. Each is a one-line change in the real code, enabled by a
`Config` field, and each has a test that names a seed on which the simulator detects it and checks that the
same seed passes without the defect.

| defect | what it does | caught by |
|---|---|---|
| `forget-vote` | the vote is left out of the persisted hard state | election safety |
| `ack-before-fsync` | replies and messages leave before the log is synced; it is synced every eighth flush | log divergence |
| `stale-read` | a leader answers reads without a leadership round | linearizability |
| `no-truncate` | a follower keeps conflicting entries instead of replacing them | log divergence |
| `short-quorum` | commit needs one replica fewer than a majority | log divergence |

A sixth defect, committing entries from older terms by counting replicas (figure 8 of the Raft paper), was
implemented and run for about 10,000 seeds across earlier versions of the fault mix. The simulator never
found it, so it was removed rather than listed as caught. The correct code only commits by counting replicas for entries of the leader's own term; no test targets
that rule directly.

## Extension point

`StateMachine` has four methods: `apply`, `query`, `snapshot`, `restore`. `examples/lock_service.rs`
replicates a lock service with fencing tokens through the same `Node`, runs it in the simulator with its own
sequential model, and checks the history.
