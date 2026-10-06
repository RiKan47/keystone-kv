# Keystone KV

A small in-memory key-value server in Go, built in stages to understand concurrency, persistence, and replication.

## See it working

For a quick look, read the [recorded demo](docs/demo-output.txt). For an explanation with design diagrams, see the [demo guide](docs/demos.md).

Snapshots are optional. See the [persistence walkthrough](docs/persistence-output.txt) and [persistence demo](scripts/persistence_demo.py) for checkpoint recovery and its limits.

Replication is also opt-in. See the [replication demo](scripts/replication_demo.py) for a leader and read-only follower walkthrough.

The [recorded benchmark results](docs/benchmarks.md) include the workload, machine details, and raw runs.

Run a self-contained walkthrough with Go 1.27+ and Python 3:

```sh
python3 scripts/walkthrough.py
```

It starts temporary servers and demonstrates shared state, expiration, pipelining, concurrent clients, and a restart. It checks every result and cleans up afterward.

## Run

Requires Go 1.27 or newer. No third-party Go dependencies.

```sh
go run ./cmd/keystone -addr 127.0.0.1:6380
```

In another terminal, use the standard-library demo (Python 3):

```sh
python3 scripts/demo.py
```

Or use basic commands through `redis-cli`:

```sh
redis-cli -p 6380 SET greeting hello
redis-cli -p 6380 GET greeting
redis-cli -p 6380 DEL greeting
```

The demo checks `PING`, `SET`, `GET`, `DEL`, missing keys, and expiration. Stop the server with Ctrl-C.

## Snapshots

Pass `-snapshot /path/to/keystone.snap` to load a snapshot at startup and save it on shutdown. With snapshots enabled, `SAVE` writes a checkpoint; periodic saves run every 30 seconds by default. Set `-snapshot-interval 0` to disable periodic saves while keeping `SAVE` and graceful-shutdown saves. Without `-snapshot`, persistence is disabled.

Snapshots are checkpoints, not a write-ahead log: a forced kill can lose writes made since the last successful save. There is no zero-loss guarantee. The format is capped at 64 MiB and uses SHA-256 to detect corruption. Expiring keys retain absolute deadlines, so downtime counts toward their TTL. On Linux, saving writes and syncs a temporary file, renames it into place, and syncs the containing directory.

An opt-in Compose override mounts a persistent volume at `/data` and points Keystone at `/data/keystone.snap`. Start it with `docker compose -f compose.yaml -f compose.persistence.yaml up --build -d`; the container runs as non-root and the mounted directory is writable by that user. The regular Compose setup remains in-memory.

## Expiration

Try expiration directly:

```sh
redis-cli -p 6380 SET session active EX 10
redis-cli -p 6380 TTL session
redis-cli -p 6380 PTTL session
```

## Docker

With Docker Engine and the Compose plugin installed:

```sh
docker compose up --build -d
python3 scripts/demo.py
docker compose down
```

If your user cannot access the Docker socket, prefix the Docker commands with `sudo`. The container listens on all interfaces internally; Compose publishes it only on host loopback at port 6380. The image runs as a non-root user, with a read-only filesystem and a 128 MiB container memory limit. Exceeding that limit can kill the process; the server does not yet enforce a keyspace budget.

With the base Compose file, stopping or recreating the container loses its keys. The opt-in persistence override stores snapshots in a named volume.

## Current behavior

The server implements a binary-safe RESP2 subset over TCP:

| Command | Result |
| --- | --- |
| `PING [message]` | `PONG`, or the supplied message |
| `SET key value [EX seconds \| PX milliseconds]` | Store a string with optional expiration; return `OK` |
| `GET key` | Return a string, or a null bulk reply for a missing key |
| `DEL key [key ...]` | Return the number of existing keys removed |
| `TTL key` / `PTTL key` | Remaining seconds/milliseconds; `-1` for persistent keys, `-2` for missing keys |
| `SAVE` | Write a checkpoint when a snapshot path is configured |
| `INFO` | Return JSON role and replication status |

Commands are case-insensitive. Empty keys and values are supported. Commands execute in order within a connection; concurrent clients share one store. A single command is atomic, but a sequence of commands is not a transaction. Pipelining is supported.

Expiration durations must be positive integers that fit in a Go duration. Plain `SET` removes a previous expiration; `SET` with `EX` or `PX` replaces it. Expired keys are invisible at their deadline, and `DEL` does not count them. TTL replies truncate remaining time to whole units, so a live key with less than one second remaining reports `TTL` as `0`.

Reads remove expired keys lazily. A background worker also removes up to 128 expired keys every 100 ms using a deadline heap. Large expiration bursts can leave a cleanup backlog, but those keys remain invisible to commands. Refreshing a key replaces its heap node instead of accumulating stale timers.

The server accepts up to 128 connections. Each command read and response write has a 30-second deadline. Requests allow at most 1,024 arguments, 1 MiB per argument, and 4 MiB of argument payload in total. Malformed requests receive a protocol error and the connection closes; command errors leave the connection usable.

Total stored data has no memory cap yet; TTL does not prevent OOM. Replication is asynchronous and has no follower acknowledgements, quorum, write-ahead log, election, or automatic failover. A disconnected follower can serve stale reads, and reconnect installs a full snapshot that replaces its keyspace. If a crashed leader restores an older checkpoint, resynchronization also removes newer writes already seen by its follower. Sequences belong to the running source stream and do not promise global durability. There is no authentication, TLS, or general Redis compatibility. Keep the replication listener on a private network. The [recorded workload](docs/benchmarks.md) is a local baseline, not a production capacity or scaling claim.

## Check

```sh
go vet ./...
go test -race ./...
go build -o bin/keystone ./cmd/keystone
go build -o bin/kvbench ./cmd/kvbench
go test ./internal/resp -fuzz=FuzzReadCommand -fuzztime=10s
go test ./internal/store -fuzz=FuzzDecodeSnapshot -fuzztime=10s
```

Tests exercise concurrent clients, connection limits, read-only followers, pipelining, binary and empty values, malformed and oversized requests, and shutdown during an unfinished request. Expiration tests use a controlled clock for boundary conditions, refresh behavior, bounded cleanup, and comparison against a reference model. Snapshot and replication tests cover corruption, downtime, ordered changes, and reconnects. GitHub Actions runs formatting, vet, race tests, both Go builds, the guided demos, a benchmark smoke test, and a Docker Compose smoke test on pull requests and `main`.

## Roadmap

1. **TCP server (complete):** RESP2 requests, concurrent connections, `PING`, `SET`, `GET`, `DEL`.
2. **Containers (complete):** Docker packaging, Compose setup, container smoke checks.
3. **Expiration (complete):** `SET` with expiration, lazy expiry, bounded background cleanup.
4. **Snapshots (complete):** validated checkpoint files, atomic replacement, and restart recovery.
5. **Replication (complete):** ordered change streaming, reconnect and full resynchronization, and documented consistency limits.
6. **Measurements (complete):** a reproducible local workload with per-run throughput and latency distributions. Production capacity and failure-recovery measurements remain open questions.

Each phase lands on its own branch and merges into `main` after checks pass. The project will document measured behavior rather than assume performance or durability guarantees.

Completed phase branches stay on the remote. Annotated version tags identify merged milestones: `v0.1.0` (core server), `v0.1.1` (containers), `v0.1.2` (protocol fix), `v0.2.0` (expiration), `v0.2.1` (guided demos), `v0.3.0` (snapshots), `v0.4.0` (replication), and `v0.5.0` (measurements).

See [CONTRIBUTING.md](CONTRIBUTING.md) for the workflow, [docs/design.md](docs/design.md) for design decisions, and [docs/learning.md](docs/learning.md) for a guided reading path.
