# Benchmarks

```sh
scripts/bench.sh                              # builds, then runs everything below
SKIP_`tests/cluster.rs` starts three `castor serve` processes, sends writes from eight threads, kills the leader
with `SIGKILL` and times how long it takes until a write succeeds again. Five runs on a release build:
99, 108, 115, 145 and 314 ms. Election timeouts are 100 to 200 ms with 10 ms ticks. In every run every
acknowledged write was still present afterwards, and the test fails if recovery takes longer than 3 seconds.
All three processes ran on one machine and one disk.

```sh
CASTOR_FAILOVER_RUNS=5 cargo test --release --test cluster killing -- --nocapture
```=1 scripts/bench.sh              # only the throughput table
CASTOR_BENCH_DIR=/mnt/ssd scripts/bench.sh    # put the logs on another disk
```

The script starts one node and then three nodes on 127.0.0.1 (ports from 41400), finds the leader, runs
`redis-benchmark` against it, prints the table below, and then runs the failover test. It needs
`redis-benchmark` and `redis-cli` (`valkey-benchmark` and `valkey-cli` work if they are installed under those
names). Every node logs into a fresh directory under `CASTOR_BENCH_DIR` (default `target/`). Use a directory
on a real disk: on tmpfs `fsync` costs nothing and the numbers mean nothing.

## Conditions of the figures below

* Linux 7.3.9, six hardware threads, shared by the benchmark client, the server nodes and whatever else the
  machine was running. Load average 3.2 when the script started; other projects were using the machine as well.
* Logs on btrfs on an NVMe disk. The script measures one synchronous 4 KiB write on that disk: 388 µs.
* **All three nodes share one machine and one disk.** The three-node figures show how much work the code does
  per request, not how a cluster of three machines would behave.
* The benchmark tool installed here is `valkey-benchmark 9.2.2` under the name `redis-benchmark`; it is not
  the Redis project's own tool. 50 clients, 16-byte values, random keys out of 100,000, 20,000 writes or
  100,000 reads per row. One run.
* `fsync` happens before every acknowledgement. Nothing was tuned.

## Results

| scenario                   | nodes | clients | pipeline | requests/s  | avg ms  | p50 ms  | p99 ms  |
|----------------------------|-------|---------|----------|-------------|---------|---------|---------|
| SET, fsync before ack      |     1 |      50 |        1 |       42553 |    1.10 |    1.09 |    1.49 |
| SET, one client            |     1 |       1 |        1 |        1755 |    0.56 |    0.54 |    0.72 |
| SET, pipelined             |     1 |      50 |       16 |      281690 |    2.62 |    2.63 |    3.50 |
| INCR                       |     1 |      50 |        1 |       39448 |    1.20 |    1.14 |    1.82 |
| GET, ReadIndex per batch   |     1 |      50 |        1 |      137552 |    0.20 |    0.21 |    0.32 |
| SET, fsync before ack      |     3 |      50 |        1 |       12796 |    3.83 |    3.76 |    9.49 |
| SET, one client            |     3 |       1 |        1 |         782 |    1.27 |    1.25 |    1.67 |
| SET, pipelined             |     3 |      50 |       16 |      160000 |    4.70 |    4.68 |   10.36 |
| INCR                       |     3 |      50 |        1 |       12508 |    3.92 |    3.78 |   11.57 |
| GET, ReadIndex per batch   |     3 |      50 |        1 |      106045 |    0.34 |    0.34 |    0.54 |

How to read it:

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
99, 108, 115, 145 and 314 ms. Election timeouts are 100 to 200 ms with 10 ms ticks. In every run every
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
