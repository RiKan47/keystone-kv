# Try Keystone

## Just see what it does

Read the [recorded walkthrough](demo-output.txt), captured from a real run of this checkout. It shows shared state, missing versus empty values, expiration, rejected commands, pipelining, concurrent clients, and data loss after a restart. No setup is needed to read it.

## Run the same walkthrough

Requires Go 1.27+ and Python 3. From the repository root:

```sh
python3 scripts/walkthrough.py
```

The script builds into a temporary directory, starts a server on a random loopback port, checks each result, demonstrates a restart, and removes its processes and build. It does not use or stop your existing server. This is a behavior demonstration, not a performance benchmark.

For Docker, use the existing service demo:

```sh
docker compose up --build -d
python3 scripts/demo.py
docker compose down
```

Use `sudo` for Docker commands if your user cannot access the socket. The Compose demo checks the container's command and expiration behavior; the walkthrough also demonstrates process restart and multiple clients.

## Snapshot recovery

Run `python3 scripts/persistence_demo.py` for a checkpoint walkthrough. It exercises `SAVE`, demonstrates loss after SIGKILL before the next checkpoint, checks that expiration continues through downtime, verifies a graceful-shutdown save, and confirms that a checksum mismatch is rejected at startup. The [recorded output](persistence-output.txt) is available without running it. This demo checks behavior; it establishes no zero-loss, speed, or general durability guarantee.

Snapshots are off by default. To use the persistent Compose volume, layer the opt-in override onto the base file:

```sh
docker compose -f compose.yaml -f compose.persistence.yaml up --build -d
python3 scripts/demo.py
docker compose -f compose.yaml -f compose.persistence.yaml down
```

The override mounts a named volume at `/data` and enables `/data/keystone.snap`; the service runs as non-root with write access to the mounted directory. The base Compose setup has no volume.

## Asynchronous replication

Run `python3 scripts/replication_demo.py` to start a temporary leader and follower. It checks snapshot catch-up, ordered SET/DEL changes, read-only follower behavior, absolute expiry, stale reads while disconnected, and full keyspace replacement after reconnect. The [recorded output](replication-output.txt) is available without running it. This demonstrates selected behavior; it promises no replication lag bound, quorum, or automatic failover.

To run the opt-in Compose pair:

```sh
docker compose -f compose.yaml -f compose.replication.yaml up --build -d
redis-cli -p 6380 SET greeting hello
redis-cli -p 6382 GET greeting
docker compose -f compose.yaml -f compose.replication.yaml down
```

The leader serves clients on port 6380 and replication on private port 6381. The follower serves reads on 6382 and rejects `SET` and `DEL`. `INFO` returns JSON status; on a follower, inspect `ready`, `connected`, `sequence`, and `last_error`. A disconnected follower can return stale data while reconnecting.

## Local benchmark

Run `python3 scripts/benchmark.py --requests 20000 --repeats 3 --clients 1 8 32 --output docs/benchmark-results.json` to reproduce the recorded local workload. Read the [method and results](benchmarks.md) before comparing runs; this measures loopback request round trips and includes client connection startup in throughput.

## Follow a request

```mermaid
flowchart LR
    A[Client A] --> L[TCP listener]
    B[Client B] --> L
    L --> H[One handler per connection]
    H --> P[RESP2 parser]
    P --> C[Command validation]
    C --> S[Shared map and deadline heap]
    S --> R[RESP2 reply]
    R --> H
    T[Cleanup ticker] --> S
```

1. The listener accepts a connection and starts its handler.
2. The parser reads an array of length-prefixed strings. A request may arrive in several TCP reads, or several requests may arrive together.
3. The handler validates the command before changing state.
4. The store locks its shared data for the operation. Clients have separate connections but share this keyspace.
5. The handler writes and flushes a reply. Commands from that connection execute in order.

For `SET color blue`, the wire request is:

```text
*3\r\n$3\r\nSET\r\n$5\r\ncolor\r\n$4\r\nblue\r\n
```

`*3` means three arguments. Each `$length` precedes exactly that many bytes. The response is `+OK\r\n`. This framing is why values can contain newlines without ending a command.

## Understand expiration

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Store
    participant H as Deadline heap
    C->>S: SET session active PX 200
    S->>H: Add one node at now + 200 ms
    S-->>C: OK
    Note over S,H: Time reaches the deadline
    C->>S: GET session
    S->>S: Recheck current entry under write lock
    S->>H: Remove the expired entry's node
    S-->>C: Missing key
```

Expiration makes the key logically absent at the deadline. A read can remove it lazily; the background worker also removes up to 128 due entries per tick. The live walkthrough proves command visibility, not which removal path happened first. Controlled-clock tests cover boundary conditions and cleanup budgets.

Refreshing a key replaces its heap node, so one repeatedly refreshed key still owns one timer. Plain `SET` clears the deadline. Invalid expiration values leave the old value intact.

## Read the implementation

| What you want to understand | Start here |
| --- | --- |
| Process startup and shutdown | [main.go](../cmd/keystone/main.go) |
| Connections, command dispatch, and cleanup lifecycle | [server.go](../internal/server/server.go) |
| Request framing and reply encoding | [resp.go](../internal/resp/resp.go) |
| Shared state and expiration checks | [store.go](../internal/store/store.go) |
| Deadline heap and timer replacement | [expiration.go](../internal/store/expiration.go) |
| Expiration correctness examples | [expiration_test.go](../internal/store/expiration_test.go) |

Continue with the [learning notes](learning.md) for experiments and questions, or [design decisions](design.md) for the tradeoffs and limits.
