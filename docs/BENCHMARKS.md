# Benchmarks

```sh
scripts/bench.sh                              # builds, then runs everything below
SKIP_FAILOVER=1 scripts/bench.sh              # only the throughput table
CASTOR_BENCH_DIR=/mnt/ssd scripts/bench.sh    # put the logs on another disk
```

The script starts one node and then three nodes on 127.0.0.1 (ports from 21400), finds the leader, runs
`redis-benchmark` against it, prints the table below, and then runs the failover test. It needs
`redis-benchmark` and `redis-cli` (`valkey-benchmark` and `valkey-cli` work if they are installed under those
names). Every node logs into a fresh directory under `CASTOR_BENCH_DIR` (default `target/`). Use a directory
on a real disk: on tmpfs `fsync` costs nothing and the numbers mean nothing.

## Conditions of the figures below

* Intel i7-13620H, Linux 7.3.9, ten hardware threads, shared by the benchmark client and the server nodes. No other
  program used more than a few percent of the CPU.
* Logs on btrfs on a consumer NVMe SSD. The script measured one synchronous 4 KiB write at 407 µs just before the run.
  **Under steady load the same disk stalls.** A plain loop of 4 KiB writes with `fdatasync`, run on its own, had no
  sync above 10 ms out of 1,500 when the disk had rested, and 163 out of 1,500 (up to 34 ms) after a stretch of
  synced writes. The rows after the first one were measured in that state.
* **All three nodes share one machine and one disk.** The three-node figures show how much work the code does
  per request, not how a cluster of three machines would behave.
* The benchmark tool installed here is `valkey-benchmark 9.2.2` under the name `redis-benchmark`; it is not
  the Redis project's own tool. 50 clients, 16-byte values, random keys out of 100,000, 20,000 writes or
  100,000 reads per row. One run.
* `fsync` happens before every acknowledgement. Nothing was tuned.

## Results

| scenario                   | nodes | clients | pipeline | requests/s  | avg ms  | p50 ms  | p99 ms  |
|----------------------------|-------|---------|----------|-------------|---------|---------|---------|
| SET, fsync before ack      |     1 |      50 |        1 |       46948 |    1.01 |    0.90 |    5.72 |
| SET, one client            |     1 |       1 |        1 |         430 |    2.32 |    0.47 |   20.09 |
| SET, pipelined             |     1 |      50 |       16 |      145985 |    5.29 |    2.14 |   19.28 |
| INCR                       |     1 |      50 |        1 |       10241 |    4.82 |    0.98 |   18.54 |
| GET, ReadIndex per batch   |     1 |      50 |        1 |      228310 |    0.12 |    0.11 |    0.21 |
| SET, fsync before ack      |     3 |      50 |        1 |        3890 |   12.78 |   15.93 |   25.33 |
| SET, one client            |     3 |       1 |        1 |         196 |    5.10 |    1.14 |   21.45 |
| SET, pipelined             |     3 |      50 |       16 |       35461 |   21.25 |   23.44 |   46.69 |
| INCR                       |     3 |      50 |        1 |        2875 |   17.32 |   18.29 |   33.89 |
| GET, ReadIndex per batch   |     3 |      50 |        1 |      191939 |    0.19 |    0.19 |    0.32 |

How to read it:

* Writes wait for the disk, reads do not. The rows with writes would change most on a disk that does not stall.
* With 50 clients one `fsync` covers many writes (group commit), so throughput is far above one divided by
  the `fsync` time. A single client pays for a whole `fsync` per request.
* Three nodes are slower than one because a write waits for a second node to make it durable, and the
  leader sends and receives for two followers on the same machine.
* A `GET` goes through ReadIndex: a heartbeat round that confirms leadership, shared by all reads that
  arrive together. It does not touch the disk.
* No other software was benchmarked, so there is no comparison.

## Failover

`tests/cluster.rs` starts three `castor serve` processes, sends writes from eight threads, kills the leader
with `SIGKILL` and times how long it takes until a write succeeds again. Five runs on a release build:
302, 321, 388, 425 and 524 ms. Election timeouts are 300 to 600 ms with 10 ms ticks. In every run every
acknowledged write was still present afterwards, and the test fails if recovery takes longer than 3 seconds.
All three processes ran on one machine and one disk.

```sh
CASTOR_FAILOVER_RUNS=5 cargo test --release --test cluster killing -- --nocapture
```

## Simulator speed

`castor soak` ran 6,000 seeds in 81 seconds and 24,000 seeds in 321 seconds on six threads of the same
machine (about 75 seeds per second), checking 30 and 121 million operations for linearizability.

```sh
COUNT=6000 JOBS=6 scripts/soak.sh
```
