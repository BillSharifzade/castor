# castor

A replicated key-value store that speaks the Redis protocol, built on Raft, together with a deterministic simulator that tries to break it and a linearizability checker that judges every run.

![Seed 7: three nodes, 23 virtual seconds, two partitions, eleven crashes. Yellow is a leader.](assets/timeline.svg)

That picture is real output: `castor sim --seed 7 --svg assets/timeline.svg`. Every row is computed from the run. Yellow bars are leaders and are labelled with their term, `×` is a crash, grey bands are partitions, the line is the commit index and the bars are acknowledged client requests per interval. The verdict at the bottom comes from the checker. The same run in a terminal (an excerpt):

```
castor sim  seed 7   3 nodes   23.0 s virtual   128335 events

         0s                   5s                    10s                   15s                  20s
         ┬─────────┬─────────┬─────────┬─────────┬─────────┬─────────┬─────────┬─────────┬─────────┬─────────
  n1     ██×▁▁▁×▁▁▁▁▃▁▁▁▁▃▃▁▁▁▁▁▃▁▁▁▁▁▁▁▁▁×   ▃▁▁▁▁▁█████████████████████████████████████████████████████████
  n2     ▃▁█████████× ▁▁▁██▃▃▃▃▃▃▃▃▃▃×▁▁▁▁▁▁▁▁█████××▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁
  n3     ▃▁▁▁▁▁▁▁▁▁▁████×▃██████×██×██████████×  ▃▃▃▃▃▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁

  leader 1122222222233333233333333333333333333322222111111111111111111111111111111111111111111111111111111111
  net                     ░{1 3}|{2}░░           ░░░░░
         ...
         no violation linearizable (6111 operations, 7380 search steps)
```

The full text is in [`assets/timeline.txt`](assets/timeline.txt).

## Try it in a minute

Needs Rust 1.98 or newer on Linux or macOS. `redis-cli` is optional.

```sh
cargo build --release

# 1. Replay a simulated run and draw it. Change the seed to get a different run.
target/release/castor sim --seed 7
target/release/castor sim --seed 7 --svg timeline.svg

# 2. Run a three-node cluster on this machine.
target/release/castor keygen --out key
for i in 1 2 3; do
  target/release/castor serve --id $i \
    --node 1=127.0.0.1:7001,127.0.0.1:8001 \
    --node 2=127.0.0.1:7002,127.0.0.1:8002 \
    --node 3=127.0.0.1:7003,127.0.0.1:8003 \
    --data-dir data$i --key-file key &
done
redis-cli -c -p 7001 SET greeting hello    # -c follows the redirect to whichever node is leader
redis-cli -c -p 7001 GET greeting
kill %1 %2 %3                              # stop the cluster

# 3. Run the simulator on 2,000 seeds; it prints totals and the first failing seeds, if any.
scripts/soak.sh
```

A follower answers `-MOVED 0 host:port` with the leader's address, so `redis-cli -c` follows it and most client libraries do not. Everything binds to 127.0.0.1 unless you give another address.

## How it works

```
 RESP clients            peers
      |                    |
   server.rs  -- one thread owns the node
      |
   node.rs   group commit: append, one fsync, then reply and send
    /    \
 raft/   wal.rs        raft/ is a pure state machine: no I/O, no clock, no randomness
```

* `raft/` takes messages, ticks and proposals and returns a `Ready`: what to persist, what to send, what to apply. It implements elections with pre-vote, log replication, snapshots with compaction, and ReadIndex reads. Nothing in it can do I/O, so the same code runs in the server and in the simulator.
* `node.rs` drives it. Everything that arrived since the last flush is written to the log in one append and made durable by one `fsync`. Only then are messages sent and clients answered, so no client is told "ok" about a write that a crash could undo.
* `wal.rs` is an append-only file of checksummed records. Recovery cuts the file at the first record that is torn or fails its checksum.
* `sim/` replaces the network, the disk and the clock with simulated ones and runs the same `Node`, `Raft` and `Wal`. One seed fixes everything. It injects partitions, delay, loss, reordering, duplication, crashes, lost unsynced writes and torn writes, and a linearizability checker judges the clients' history.

[`docs/DESIGN.md`](docs/DESIGN.md) has the details.

## What has been checked

**Tests:** 89 tests, all passing: 71 unit tests (including property tests), 8 network tests against a running server, 3 cluster tests with real processes, 5 simulation tests and 2 tests in the worked example. Run them with `cargo test --all-features`. `cargo fmt --check` and `cargo clippy --all-targets --all-features -- -D warnings` are clean.

**The simulator finds real defects.** With the `bugs` feature, five deliberately broken variants can be switched on. Each has a test that names a seed, shows that the simulator reports a violation on it, and shows that the same seed passes with the defect off.

| defect | seed | what the simulator reports |
|---|---|---|
| vote not persisted | 439 | two leaders in one term |
| acknowledge before `fsync` (syncs every eighth flush) | 5 | nodes applied different entries at one index |
| leader answers reads without a leadership round | 14 | history is not linearizable |
| follower keeps conflicting entries | 4 | nodes applied different entries at one index |
| commit needs one replica fewer than a majority | 0 | nodes applied different entries at one index |

```sh
cargo run --release --features bugs -- sim --seed 439 --bug forget-vote
```

A sixth variant, committing entries of earlier terms by counting replicas (figure 8 in the Raft paper), was run for about 10,000 seeds across earlier versions of the fault mix and was never caught. I removed it instead of listing it. That is a gap in what the simulator can find, and it says nothing about whether the correct code is right on that point.

**The correct code survives many seeds.** Seeds 0 to 4999 all passed, in two runs of 2,000 and 3,000 seeds: 26.7 million operations checked for linearizability, 50,618 crashes, 11,982 partitions and 31,743 elections, with the checker's budget exhausted on none of them (32 hours of virtual time, 627 seconds of real time in total on two threads of a machine with a load average around 25 to 35). CI runs the first 60 seeds on every push. I did not run more than 5,000.

```sh
COUNT=2000 JOBS=2 scripts/soak.sh
```

**The checker is tested both ways.** On known-linearizable histories, on known-non-linearizable ones (a stale read, reads going back in time, two successful compare-and-swaps, readers that disagree about the order of two writes), on histories generated from a real register, and on those with one read corrupted. When the search runs out of budget it reports *unknown*, never *linearizable*, and the soak run counts those seeds.

**Three real processes.** `tests/cluster.rs` starts three `castor serve` processes, sends writes from eight threads, `SIGKILL`s the leader, and checks that every write that was acknowledged is still there afterwards and that writes start succeeding again.

**Hostile input.** The RESP parser and the peer protocol are tested with arbitrary bytes, truncation at every point, oversized lengths and unterminated lines. Over TCP, `tests/network.rs` sends eight kinds of malformed client input and several kinds of bad peer connection to a running server and checks that it refuses them and keeps serving.

## Measured results

**Failover.** `tests/cluster.rs` kills the leader of a three-process cluster while eight threads write, and times how long it takes until a write succeeds. Five runs gave 174, 174, 177, 210 and 350 ms (election timeouts are 100 to 200 ms and ticks are 10 ms). These came from the unoptimised test build on a loaded machine, with the three processes on one disk. `CASTOR_FAILOVER_RUNS=5 cargo test --all-features --test cluster killing -- --nocapture` reproduces them. In every run, every acknowledged write was still there afterwards. The test fails if recovery takes longer than 3 seconds.

Throughput and latency use `redis-benchmark` and fsync before every acknowledgement. The binary called `redis-benchmark` on the machine I used is Valkey's `valkey-benchmark 9.2.2`, so these are not figures from the Redis project's own tool.

```sh
scripts/bench.sh
```

One run on Linux 7.3.9 on six hardware threads, with the benchmark client, the server nodes and everything else on the machine sharing them. **The machine was heavily loaded by other programs: the load average was 27 during the run.** The log directory was on btrfs on an NVMe disk, where a synchronous 4 KiB write took 1.7 ms. Defaults of the script: 50 clients, 16-byte values, 20,000 writes or 100,000 reads per row.

| scenario                   | nodes | clients | pipeline | requests/s  | avg ms  | p50 ms  | p99 ms  |
|----------------------------|-------|---------|----------|-------------|---------|---------|---------|
| SET, fsync before ack      |     1 |      50 |        1 |        5765 |    7.86 |    7.21 |   20.00 |
| SET, one client            |     1 |       1 |        1 |         409 |    2.43 |    2.31 |    8.69 |
| SET, pipelined             |     1 |      50 |       16 |       37244 |   18.69 |   16.80 |   39.84 |
| INCR                       |     1 |      50 |        1 |        5736 |    8.03 |    6.95 |   26.51 |
| GET, ReadIndex per batch   |     1 |      50 |        1 |       11574 |    3.38 |    2.98 |   10.55 |
| SET, fsync before ack      |     3 |      50 |        1 |        2678 |   18.09 |   17.10 |   40.48 |
| SET, one client            |     3 |       1 |        1 |         139 |    7.14 |    6.22 |   20.94 |
| SET, pipelined             |     3 |      50 |       16 |       22447 |   32.65 |   31.47 |   57.25 |
| INCR                       |     3 |      50 |        1 |        2876 |   16.80 |   15.20 |   43.90 |
| GET, ReadIndex per batch   |     3 |      50 |        1 |       20708 |    1.91 |    1.92 |    5.25 |

I have not measured a quiet machine. Run the script on yours.

How to read it: with 50 clients one `fsync` covers many writes, so throughput is far above one over the `fsync` time; a single client pays for a whole `fsync` per request. Three nodes are slower than one because every write waits for a second node to make it durable. All three nodes write to the same disk and run on the same machine, so this says how much work the code does per request, not how a real cluster on three machines would behave. The `GET` rows are noisy: the three-node figure being higher than the one-node figure is a sign of the load on the machine, not of anything in the code. I did not compare Castor with any other software.

## Design decisions

* **Redirect, not forward.** A follower tells the client where the leader is. Forwarding adds a hop and makes the outcome of a write harder to know. Clients that do not follow redirects must be pointed at the leader.
* **Unknown is a real answer.** If the leader changes while a write is in flight, the client gets `-UNKNOWN`, because the write may still commit. `-MOVED` and `-TRYAGAIN` mean the command did not run.
* **Reads go through ReadIndex.** Concurrent reads share one round of heartbeats. A new leader defers reads until it has committed an entry of its own term.
* **One thread owns the node.** The tokio side parses and frames; one thread runs Raft and the log, so there is no locking in the protocol path.
* **The log is append-only.** Truncating a conflicting suffix is a record, not a file operation, so a crash can only damage the end of the file.
* **The simulator runs the real code.** It does not model the protocol; it replaces the network, disk and clock.

## Extending it

`StateMachine` has four methods: `apply`, `query`, `snapshot`, `restore`. `examples/lock_service.rs` replicates a lock service with fencing tokens through the same `Node`, runs it in the simulator with its own model and workload, and checks that history. `cargo run --release --example lock_service` runs it on many seeds.

## Security

**Threat model.** The peer port faces other cluster nodes, possibly over a network where an attacker can read, inject, modify, replay and reorder packets, and can connect and send bytes. Nodes share one key (`castor keygen` makes 32 random bytes; the minimum accepted is 16). A connection starts with a three-message handshake using HMAC-SHA-256 over both nodes' ids and fresh nonces, and every frame afterwards carries an HMAC tag over its sequence number, length and payload under a key derived from that handshake.

**What that protects.** Someone without the key cannot join, inject or alter messages, or replay a recorded frame on another connection or at another position. Frame sizes and all parse paths are bounded, and the parsers have no `unwrap` or panic reachable from the input.

**What it does not protect.**

* Messages are not encrypted. Anyone on the path can read your data.
* The key is shared. A node that is compromised can speak as any node, and there is no per-node identity or key rotation.
* There is no forward secrecy.
* The client (RESP) port has no authentication at all. Do not expose it. Both ports bind to 127.0.0.1 unless you say otherwise.
* The log and snapshot files are not encrypted, and the key file is read as given (a warning is printed if others can read it).
* A client can still use up a node's connections and CPU within the limits in the code: a connection cap, size caps on commands and values, and timeouts for slow or partial requests.

**There has been no independent audit.** The authentication is HMAC-SHA-256 from the `hmac` and `sha2` crates and a handshake of my own design, so treat it as unreviewed.

## Limits

* No membership changes. The set of nodes is fixed when the cluster starts. No learners, no leadership transfer.
* A snapshot travels in one message, at most 64 MiB, so the state a node can hold is bounded by that when it has to catch up.
* Corruption in the middle of the log is treated like a torn tail and the log is cut there. That is safe after a crash and wrong for a bit flip in old data, which would silently shorten the log.
* No key expiry. `SET` with `EX`, `PX` or `GET` options is refused. Only a subset of Redis commands is implemented (`PING`, `ECHO`, `GET`, `MGET`, `SET` with `NX` and `XX`, `DEL`, `EXISTS`, `DBSIZE`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `MSET`, `INFO` and a few handshake commands). All data lives in memory.
* The linearizability checker has a search budget. A history it cannot decide is reported as unknown.
* The simulator tests the keys and operations its workload generates (single-key operations on a few hot keys). It does not exercise multi-key commands.
* The simulator's disk model is mine. It does not reproduce every way real storage fails (for example a reordered write across files or a lying `fsync`).
* The failover test and `scripts/bench.sh` need a Unix system. Everything was measured on one Linux machine.
* The throughput numbers are from one run on a heavily loaded machine; see above.

## Layout

```
src/raft/       the protocol                  src/sim/     simulator, nemesis, timeline renderer
src/node.rs     driver, group commit          src/lin.rs   linearizability checker
src/wal.rs      log and snapshot files        src/server.rs, resp.rs, commands.rs, peer.rs
tests/          network, cluster, simulation  examples/    a second state machine
scripts/        bench.sh, soak.sh             docs/        DESIGN.md
```

Licensed under either of MIT or Apache-2.0, at your option.
