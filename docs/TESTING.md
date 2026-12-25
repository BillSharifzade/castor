# Testing

```sh
cargo test --all-features        # everything below, including the real-process tests
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
```

`--all-features` turns on `bugs`, which adds the injected defects and the tests that need them. The suites
that start `castor` processes use ports 21400 to 21419 on 127.0.0.1 and serialise themselves.

## What each suite covers

| suite | what it checks |
|---|---|
| unit tests in `src/` | the Raft state machine scenario by scenario (election, pre-vote, check-quorum, ReadIndex, conflicting suffixes, snapshot catch-up, vote once per term, garbage input, figure 8), the log codec, the write-ahead log, the RESP parser and command layer, the peer protocol, the key-value store, the linearizability checker, the node identity check |
| `tests/network.rs` | a running server in-process: the command set, binary-safe values and pipelines, restart from snapshot plus log, hostile client input, slow clients, the connection limit, hostile peer connections |
| `tests/cluster.rs` | three real processes: `SIGKILL` the leader under load, redirects, `redis-cli -c` |
| `tests/storage.rs` | real processes and files: a second server on one directory, a directory started as another node or cluster, damaged logs, a key file that is not text |
| `tests/sim.rs` | the simulator on fixed seeds, determinism, that faults really are injected, and the injected defects |
| `examples/lock_service.rs` | a second state machine, run through the same simulator with its own model |

## The log files

* Every prefix of a multi-flush log recovers, and a flipped bit anywhere in a five-flush log either is refused
  with a message naming the file and offset, or lies in the last flush and is cut. The test tries every byte
  and two bit patterns.
* Recovery syncs what it read, also when nothing had to be cut.
* An interrupted snapshot install whose old log conflicts with the snapshot is dropped.
* With real processes: damage near the start of a log stops the server and leaves the file untouched; the same
  file with the byte put back starts; damage in the last record is cut and reported.

## The simulator

One seed fixes the whole run: cluster size, latencies, loss, election timing, batch sizes, the client
workload, and every fault. `castor sim --seed N` replays it. The faults are described in
[DESIGN.md](DESIGN.md). Every run is judged three ways: live invariants (one leader per term, no two nodes
applying different entries at one index), convergence and liveness once the faults stop, and a
linearizability check of the clients' history.

```sh
scripts/soak.sh                       # 2,000 seeds from 0
FROM=2000 COUNT=3000 JOBS=2 scripts/soak.sh
```

CI runs the first 60 seeds. A run counts every seed it ran and reports the first failing ones with a reason.
Seeds 0 to 29,999 of the correct implementation: 0 failures; 150.8 million operations checked; 366,272
crashes, 71,973 partitions, 224,760 elections; the checker's budget ran out on 15 seeds (reported as unknown).
402 seconds on six threads, in two runs.

## Injected defects

With `--features bugs`, `castor sim --seed N --bug NAME` runs a deliberately broken variant. Each has a test
that names a seed, asserts that the simulator reports a violation on it and asserts that the same seed passes
without the defect.

| defect | seed | what the simulator reports |
|---|---|---|
| vote not persisted (`forget-vote`) | 439 | two leaders in one term |
| acknowledge before `fsync` (`ack-before-fsync`) | 9 | nodes applied different entries at one index |
| leader answers reads without a leadership round (`stale-read`) | 18 | history is not linearizable |
| follower keeps conflicting entries (`no-truncate`) | 10 | nodes applied different entries at one index |
| commit with one replica fewer than a majority (`short-quorum`) | 0 | nodes applied different entries at one index |
| recovery does not sync what it read (`skip-recovery-sync`) | 579 | nodes applied different entries at one index |

`commit-old-term` is checked by a directed test, `figure_8` in `src/raft/tests.rs`. Random seeds never found it
in about 10,000 earlier runs, so the schedule from figure 8 of the Raft paper is replayed on hand-built nodes
instead: with the term check the old entry is not committed, without it the entry is committed and a later
leader overwrites it.

## The checker

`src/lin.rs` is tested on histories known to be linearizable and histories known not to be: a stale read,
reads going back in time, two successful compare-and-swaps, readers that disagree about the order of two
writes. It is also tested on histories generated from a real register (always accepted) and on those with one
read corrupted. When the search runs out of its step or memory budget it reports *unknown*, never
*linearizable*, and the soak run counts such seeds.

## Hostile input

The RESP parser and the peer protocol are tested with arbitrary bytes, truncation at every point, oversized
lengths and unterminated lines. `tests/network.rs` sends eight kinds of malformed client input and several
kinds of bad peer connection to a running server and checks that it refuses them and keeps serving.

## What is not tested

* The disk model is the simulator's own. It does not reproduce reordered writes across files or an `fsync`
  that lies.
* Real power cuts were not performed; the process-kill tests use `SIGKILL`.
* The simulator exercises single-key operations on a few hot keys.
* The linearizability checker gives up on very long, very concurrent histories instead of deciding them.
