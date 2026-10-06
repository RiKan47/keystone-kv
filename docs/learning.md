# Learning notes

This file grows with the implementation. Each phase records the path through the code, the main tradeoff, and a small experiment to run yourself.

## Phase 1: follow a request

Read these files in order:

1. `cmd/keystone/main.go`: opens the listener and converts Ctrl-C or SIGTERM into context cancellation.
2. `internal/server/server.go`: accepts connections and runs one handler goroutine per accepted client. Follow `handle`, then `execute`.
3. `internal/resp/resp.go`: turns a byte stream into command arguments. The parser cannot assume one network read equals one command.
4. `internal/store/store.go`: owns the map and locks. `Get` uses a shared read lock; writes use an exclusive lock.
5. `internal/server/server_test.go`: exercises the complete TCP path, including pipelining, concurrent clients, and shutdown.

A `SET color blue` request looks like this on the wire (`\r\n` is a CRLF pair):

```text
*3\r\n$3\r\nSET\r\n$5\r\ncolor\r\n$4\r\nblue\r\n
```

The array has three bulk strings. Bulk-string lengths count bytes, so embedded newlines and null bytes remain valid data. `SET` returns `+OK\r\n`. Missing keys return `$-1\r\n`; empty values return `$0\r\n\r\n`.

## Run a small experiment

Start the server and run `scripts/demo.py`. Then open two client terminals: write a key from one and read it from the other. Restart the server and confirm the key is gone.

Read `TestFragmentedRequestAndMalformedStream`: the request is written one byte at a time, then an oversized length is sent without a payload. The server must handle both cases without relying on TCP packet boundaries or allocating the oversized payload.

## Questions to explain in your own words

- Why does an ordinary Go map need a lock when each connection has its own goroutine?
- Why can multiple readers run together, while a writer must exclude both readers and writers?
- Why is `DEL a a` counted once? Where is the operation's atomic boundary?
- Why does a command error keep the connection open, while a protocol error closes it?
- Why are request limits insufficient to bound the total memory used by stored keys?
- How does cancellation unblock a handler waiting for an unfinished request?

## Phase 2: containers

Read `Dockerfile`: a Go builder compiles a static binary, then a `scratch` runtime contains only that binary. The builder image is pinned by digest. The container runs as UID 65532 and listens on all internal interfaces so Docker can forward traffic to it.

Read `compose.yaml`: host port 6380 is published on loopback, and the service has a memory limit, process limit, read-only filesystem, and no Linux capabilities.

Try storing a key, restarting the container, and reading it again. The key disappears because container packaging adds no persistence. Explain why the container memory limit can terminate the process rather than gracefully reject a write.

The replication topology is covered in Phase 5. The opt-in Compose override keeps the replication endpoint on the service network.

## Phase 3: expiration

Read `internal/store/store.go` again, then `internal/store/expiration.go`. An entry now owns a deadline and a heap index. Trace a `SET key value PX 200` through command validation, deadline creation, and insertion into the deadline heap.

Follow `Get` when a key is expired. It releases the read lock before taking the write lock, then looks up the key again. Explain what could go wrong if that second lookup were omitted while another client overwrote the key.

Next read `Expire`: it examines the earliest deadline and stops after its budget or when the next key is live. Unlike a full map scan, the cleanup pass does not inspect every persistent key.

Run the controlled-clock tests:

```sh
go test -v ./internal/store -run 'Expiration|Overwrite|Cleanup|Refresh'
go test -v ./internal/server -run Expiration
```

`TestExpirationBoundaryAndDeleteCount` advances to one millisecond before expiry, then exactly to the deadline. `TestRepeatedRefreshDoesNotAccumulateTimers` checks that refreshing one key 1,000 times retains only one timer. `TestExpirationAgainstReferenceModel` compares random operation sequences against a simpler model.

Questions to explain:

- How do logical expiration and physical removal differ?
- Why does plain `SET` clear the old deadline?
- Why must duration validation happen before replacing a value?
- What bounds the memory used by deadline metadata? What still allows keyspace growth?
- What happens when more than 128 keys expire in one cleanup interval?

## Phase 4: snapshots

Read `internal/store/snapshot.go`, then `cmd/keystone/main.go` and the `SAVE` branch in `internal/server/server.go`. The `-snapshot PATH` option loads an existing checkpoint and enables explicit and graceful-shutdown saves. Periodic checkpoints run every 30 seconds by default; `-snapshot-interval 0` disables those while leaving explicit and graceful saves enabled.

Run `python3 scripts/persistence_demo.py` and compare it with the [recorded output](persistence-output.txt). It saves a checkpoint, kills the process with SIGKILL after another write, and confirms only checkpointed data returns. It also shows that absolute expiration deadlines continue during downtime, graceful shutdown saves, and checksum corruption prevents startup. A crash can still lose writes since the latest successful checkpoint; this is not a zero-loss guarantee.

Snapshot encoding is bounded at 64 MiB and includes a SHA-256 checksum. Saving writes and syncs a temporary file, renames it, and syncs its directory on Linux. The opt-in `compose.persistence.yaml` override mounts a volume at `/data`; the image's non-root user can write there. Try it with `docker compose -f compose.yaml -f compose.persistence.yaml up --build -d` and recreate the container to see the named volume retain the checkpoint.

## Phase 5: replication

Read `internal/store/changes.go`, `internal/replication/leader.go`, `follower.go`, and `wire.go`, then follow the `-replication-addr`, `-follow`, and `INFO` setup in `cmd/keystone/main.go`. A leader snapshots and subscribes under one store lock, then sends ordered changes. A follower installs the snapshot and applies only the next sequence; gaps cause reconnect and full resynchronization.

Run `python3 scripts/replication_demo.py` or read the [recorded output](replication-output.txt). It shows initial catch-up, read-only writes, expiry, stale reads during disconnection, and full replacement after reconnect. The queue is bounded at 128 changes and 8 MiB per follower, with at most 16 followers; slow followers disconnect without blocking leader writes. `INFO` exposes role, sequence, and follower readiness/connection/error state.

The stream is asynchronous: a successful leader write has no follower acknowledgement. There is no quorum, durable global sequence, write-ahead log, election, or automatic failover. The final demo also combines snapshots with replication: after a leader crashes, its recovered checkpoint replaces the follower and removes newer uncheckpointed writes even if the follower had already received them. Expiration depends on synchronized clocks, and no lag bound is claimed.

## Phase 6: measurements

Read `scripts/benchmark.py`, then `cmd/kvbench/main.go` and the [benchmark notes](benchmarks.md). Compare the three run-level throughput values and p99 distributions in [benchmark-results.json](benchmark-results.json); use the reported medians and ranges, not an average of percentiles. The short checklist in the benchmark notes helps assess whether a result is comparable before drawing conclusions.

The recorded workload is one request at a time per connection over loopback, with persistence and replication disabled. It is a baseline for this host and workload, not a production capacity, Redis comparison, or near-linear scaling claim.
