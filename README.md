# Keystone KV

A small in-memory key-value server in Go, built in stages to understand concurrency, persistence, and replication.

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

The demo checks the responses to `PING`, `SET`, `GET`, `DEL`, and a missing-key read. Stop the server with Ctrl-C.

## Docker

With Docker Engine and the Compose plugin installed:

```sh
docker compose up --build -d
python3 scripts/demo.py
docker compose down
```

If your user cannot access the Docker socket, prefix the Docker commands with `sudo`. The container listens on all interfaces internally; Compose publishes it only on host loopback at port 6380. The image runs as a non-root user, with a read-only filesystem and a 128 MiB container memory limit. Exceeding that limit can kill the process; the server does not yet enforce a keyspace budget.

Stopping or recreating the container loses its keys. Volumes and multiple services will be introduced when persistence and replication exist.

## Current behavior

Phase 1 implements a binary-safe RESP2 subset over TCP:

| Command | Result |
| --- | --- |
| `PING [message]` | `PONG`, or the supplied message |
| `SET key value` | Store or overwrite a string; return `OK` |
| `GET key` | Return a string, or a null bulk reply for a missing key |
| `DEL key [key ...]` | Return the number of existing keys removed |

Commands are case-insensitive. Empty keys and values are supported. Commands execute in order within a connection; concurrent clients share one store. A single command is atomic, but a sequence of commands is not a transaction. Pipelining is supported.

The server accepts up to 128 connections. Each command read and response write has a 30-second deadline. Requests allow at most 1,024 arguments, 1 MiB per argument, and 4 MiB of argument payload in total. Malformed requests receive a protocol error and the connection closes; command errors leave the connection usable.

This is an in-memory prototype: restarting loses all keys. Total stored data has no memory cap yet. There is no authentication, TLS, TTL, persistence, replication, or general Redis compatibility. Bind to loopback for local development. No performance claims have been established.

## Check

```sh
go vet ./...
go test -race ./...
go build -o bin/keystone ./cmd/keystone
go test ./internal/resp -fuzz=FuzzReadCommand -fuzztime=10s
```

Tests exercise concurrent clients, pipelining, binary and empty values, malformed and oversized requests, and shutdown during an unfinished request. GitHub Actions runs formatting, vet, race tests, a Go build, and a Docker Compose smoke test on pull requests and `main`.

## Roadmap

1. **TCP server (complete):** RESP2 requests, concurrent connections, `PING`, `SET`, `GET`, `DEL`.
2. **Expiration:** `SET` with expiration, lazy expiry, bounded background cleanup.
3. **Snapshots:** atomic snapshot replacement, validation, restart recovery.
4. **Replication:** ordered command streaming, reconnect behavior, explicit consistency guarantees.
5. **Measurements:** reproducible workloads, latency distributions, failure and recovery experiments.

Each phase lands on its own branch and merges into `main` after checks pass. The project will document measured behavior rather than assume performance or durability guarantees.

Container packaging is complete as a separate milestone between the core server and expiration.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the workflow, [docs/design.md](docs/design.md) for design decisions, and [docs/learning.md](docs/learning.md) for a guided reading path.
