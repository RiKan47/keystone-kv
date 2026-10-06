# Keystone KV

A small in-memory key-value server in Go, built in stages to understand concurrency, persistence, and replication.

## Roadmap

1. **TCP server:** RESP2 requests, concurrent connections, `PING`, `SET`, `GET`, `DEL`.
2. **Expiration:** `SET` with expiration, lazy expiry, bounded background cleanup.
3. **Snapshots:** atomic snapshot replacement, validation, restart recovery.
4. **Replication:** ordered command streaming, reconnect behavior, explicit consistency guarantees.
5. **Measurements:** reproducible workloads, latency distributions, failure and recovery experiments.

Each phase lands on its own branch and merges into `main` after checks pass. The project will document measured behavior rather than assume performance or durability guarantees.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the workflow and [docs/learning.md](docs/learning.md) for a guided reading path.
