# castor

A replicated key-value store that speaks the Redis protocol, built on Raft, with a deterministic simulator that tries to break it and a linearizability checker that judges every run.

![Seed 7: three nodes, 23 virtual seconds, partitions and crashes. Yellow is a leader.](assets/timeline.svg)

The picture is real output: `castor sim --seed 7 --svg assets/timeline.svg`. Yellow bars are leaders, labelled with their term; `×` is a crash; grey bands are partitions. The verdict comes from the checker. The terminal version is in [`assets/timeline.txt`](assets/timeline.txt).

## Try it

Needs Rust 1.98 or newer on Linux or macOS. `redis-cli` is optional; `valkey-cli` 9.2.2 behaves the same, including `-c`.

```sh
cargo build --release

# Replay a simulated run and draw it. Another seed gives another run.
target/release/castor sim --seed 7
target/release/castor sim --seed 7 --svg timeline.svg

# Three nodes on this machine.
target/release/castor keygen --out key
for i in 1 2 3; do
  target/release/castor serve --id $i \
    --node 1=127.0.0.1:7001,127.0.0.1:8001 \
    --node 2=127.0.0.1:7002,127.0.0.1:8002 \
    --node 3=127.0.0.1:7003,127.0.0.1:8003 \
    --data-dir data$i --key-file key &
done
redis-cli -c -p 7001 SET greeting hello   # -c follows the redirect to the leader
redis-cli -c -p 7001 GET greeting
kill %1 %2 %3

# The simulator on 2,000 seeds: totals, and the first failing seeds if there are any.
scripts/soak.sh
```

A follower answers `-MOVED 0 host:port` with the leader's address. `redis-cli -c` follows it; most client libraries do not and need the leader's address. Everything binds to the addresses given in `--node`. On Linux keep the ports below 32768: higher ones are handed out to outgoing connections and may be taken when a node starts.

## How it works

```
 RESP clients            peers
      |                    |
   server.rs   one thread owns the node
      |
   node.rs     group commit: append, one fsync, then reply and send
    /    \
 raft/    wal.rs      raft/ is pure: no I/O, no clock, no randomness
```

* `raft/` takes messages, ticks and proposals and returns what to persist, send and apply. It has elections with pre-vote, log replication, snapshots with compaction and ReadIndex reads. The server and the simulator run the same code.
* `node.rs` writes everything that arrived since the last flush in one append and one `fsync`, and only then sends messages and answers clients.
* `wal.rs` is an append-only log of checksummed records. Each flush records how much of the file was already synced, so recovery can tell a torn tail from damage in data that was acknowledged: the first is cut, the second stops the node from starting.
* `sim/` replaces the network, disk and clock and runs the real `Node`, `Raft` and `Wal`. One seed fixes the run: partitions, delay, loss, duplication, reordering, crashes (power cuts and process kills), lost and torn unsynced writes.

[`docs/DESIGN.md`](docs/DESIGN.md) has the details.

## What has been checked

106 tests pass with `cargo test --all-features`: 83 unit tests (including property tests and the figure 8 schedule), 8 against a running server, 3 and 5 with real processes (kill the leader; the data directory), 5 on the simulator and 2 on the worked example. `cargo fmt --check` and `cargo clippy --all-targets --all-features -- -D warnings` are clean.

Seven deliberately broken variants can be switched on with `--features bugs`. Six are caught by a named seed, and the test also checks that the seed passes without the defect:

| defect | seed | what the simulator reports |
|---|---|---|
| vote not persisted (`forget-vote`) | 439 | two leaders in one term |
| acknowledge before `fsync` (`ack-before-fsync`) | 9 | nodes applied different entries at one index |
| leader answers reads without a leadership round (`stale-read`) | 18 | history is not linearizable |
| follower keeps conflicting entries (`no-truncate`) | 10 | nodes applied different entries at one index |
| commit with one replica fewer than a majority (`short-quorum`) | 0 | nodes applied different entries at one index |
| recovery does not sync what it read (`skip-recovery-sync`) | 579 | nodes applied different entries at one index |

`commit-old-term` was not found by random seeds. It is caught by a directed test that replays figure 8 of the Raft paper.

**Seeds.** Seeds 0 to 29,999 all passed: 150.8 million operations checked for linearizability across 366,272 crashes, 71,973 partitions and 224,760 elections, 191.6 hours of virtual time, in two runs of 6,000 and 24,000 seeds that took 402 seconds on six threads. The checker ran out of its search budget on 15 of those seeds and reported *unknown* for them; the other 29,985 were decided. CI runs the first 60 seeds on every push.

**Failover.** With three real processes and eight threads writing, `SIGKILL` of the leader was followed by the first successful write after 302, 321, 388, 425 and 524 ms (release build, elections after 300 to 600 ms of silence). Every write that had been acknowledged was still there afterwards. `--election-ms` trades faster failover against tolerance for slow disks.

Throughput with `fsync` before every acknowledgement, from `scripts/bench.sh` (i7-13620H, ten hardware threads, otherwise idle, one run, one consumer SSD for all three nodes):

| scenario                   | nodes | clients | pipeline | requests/s  | avg ms  | p50 ms  | p99 ms  |
|----------------------------|-------|---------|----------|-------------|---------|---------|---------|
| SET, fsync before ack      |     1 |      50 |        1 |       46948 |    1.01 |    0.90 |    5.72 |
| SET, pipelined             |     1 |      50 |       16 |      145985 |    5.29 |    2.14 |   19.28 |
| GET, ReadIndex per batch   |     1 |      50 |        1 |      228310 |    0.12 |    0.11 |    0.21 |
| SET, fsync before ack      |     3 |      50 |        1 |        3890 |   12.78 |   15.93 |   25.33 |
| SET, pipelined             |     3 |      50 |       16 |       35461 |   21.25 |   23.44 |   46.69 |

The disk sets the pace of every `SET`. This SSD answers an `fsync` in 0.4 ms at first and then, under steady load, takes 15 to 20 ms for many of them, which is what the high p99 values show.

The full table, the conditions and the caveats are in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md), and the details of every test suite in [`docs/TESTING.md`](docs/TESTING.md).

## Design decisions

* **Redirect, not forward.** A follower names the leader. Forwarding adds a hop and makes the outcome of a write harder to know.
* **Unknown is an answer.** If leadership changes while a write is in flight the client gets `-UNKNOWN`, because the write may still commit. `-MOVED` and `-TRYAGAIN` mean the command did not run.
* **Reads use ReadIndex.** Concurrent reads share one round of heartbeats.
* **One thread owns the node.** Sockets are async; Raft and the log have a single owner and no locks.
* **Refuse rather than guess.** A second server on a data directory, a directory that belongs to another node or cluster, and a log damaged below its synced offset each stop the process with a message.

## Extending it

`StateMachine` has four methods: `apply`, `query`, `snapshot`, `restore`. `examples/lock_service.rs` replicates a lock service with fencing tokens, runs it in the simulator with its own model and workload, and checks the history: `cargo run --release --example lock_service`.

## Security

**Threat model.** The peer port faces other cluster nodes over a network where an attacker can read, inject, modify, replay and reorder packets and can connect and send bytes. Nodes share one key (`castor keygen` writes 256 random bits as hex; at least 16 bytes are required, and the file must be text). A connection starts with a three-message HMAC-SHA-256 handshake over both ids and fresh nonces, and every frame carries a tag over its sequence number, length and payload under a key derived from the handshake.

**Protected.** Without the key an attacker cannot join, inject or alter messages, or replay a frame on another connection or position. Sizes and parse paths are bounded, and no `unwrap` or panic is reachable from input.

**Not protected.**

* Messages are not encrypted. Anyone on the path can read the data.
* The key is shared: a compromised node can speak as any node. There is no per-node identity, key rotation or forward secrecy.
* The client port has no authentication. Do not expose it.
* Log and snapshot files are not encrypted.
* A client can still use up connections and CPU within the limits in the code: a connection cap, size caps on commands and values, and timeouts.

**No independent audit has been done.** The handshake is a custom design on top of `hmac` and `sha2`; treat it as unreviewed.

## Limits

* No membership changes: the nodes are fixed when the cluster starts. A node that lost its data directory must not rejoin under the same id, because it has forgotten its votes.
* A snapshot travels in one message of at most 64 MiB.
* Damage in the last group of a log looks like a torn write and is cut. Damage earlier in the log stops the node from starting.
* No key expiry. Only a subset of Redis commands is implemented, and all data is in memory.
* The simulator drives single-key operations on a few hot keys. Its disk model is its own: it does not cover reordered writes across files or an `fsync` that lies. No real power cut was performed.
* The checker has a search budget; an undecidable history is reported as unknown.
* Unix only. All measurements are from one Linux machine.

Licensed under MIT or Apache-2.0, at your option.
