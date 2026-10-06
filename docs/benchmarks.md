# Benchmark notes

## Workload and method

The recorded run uses `scripts/benchmark.py` and `cmd/kvbench` to issue RESP2 `GET` and `SET` requests to Keystone over loopback TCP. The client and server share one host. Each client keeps one connection and has at most one request in flight; pipelining is disabled. The script builds both binaries, starts a fresh server for each run, preloads 1,000 keys, and checks all timed commands completed.

Each run sends 20,000 commands across the configured clients, using 128-byte values, a 20% target write rate, and seed 47. Three successful runs were recorded per client count. Throughput timing includes worker connection setup, scheduling, network round trips, and client-side formatting and validation. Per-command latency measures the request round trip; connection setup is outside those samples. These numbers describe this workload and machine, not application-only server time.

The recorded environment is Linux 7.0.0 on ARM64, with two logical CPUs; `lscpu` identifies the CPU as Neoverse-N1. Go is 1.27.1. Snapshots and replication were disabled. The JSON records timestamp `2026-10-06T08:01:18Z`, source commit `c8595eb2154df6aa03aa7832f80725ba21bda888`, and a clean working tree.

## Results

| Clients | Median throughput (ops/s) | Median per-run p99 latency (ms) | p99 range across runs (ms) |
| ---: | ---: | ---: | ---: |
| 1 | 20,977 | 0.103 | 0.076–0.132 |
| 8 | 44,907 | 1.075 | 0.986–1.705 |
| 32 | 51,149 | 2.634 | 2.577–2.669 |

Throughput is the median of the three run-level values. For latency, each run computes p99 from that run's individual command round trips; the table reports the median of those three p99 values and their full range. Percentiles are not averaged across runs. The full per-run measurements and environment are in [benchmark-results.json](benchmark-results.json).

## Reproduce and review

From the repository root, use:

```sh
python3 scripts/benchmark.py --requests 20000 --repeats 3 --clients 1 8 32 --output docs/benchmark-results.json
```

The script records the timestamp, source commit, working-tree state, CPU/OS details, Go version, configuration, throughput, and latency percentiles. It refuses incomplete workloads. The checked-in JSON is the captured run; rerunning the command replaces it.

When reviewing a result, ask:

- Do the machine and workload settings match the run you want to compare?
- Did all three runs complete, and how wide are the throughput and p99 ranges?
- Are you comparing the reported medians without averaging percentile values or extrapolating beyond this local workload?

Treat this as a reproducible local baseline. It is not a Redis comparison, a near-linear scaling claim, or a production capacity estimate.
