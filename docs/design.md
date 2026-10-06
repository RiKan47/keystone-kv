# Phase 1 design

## Ownership and concurrency

The server owns its listener and accepted connections. Each connection has one goroutine, one buffered reader, and one buffered writer. Commands execute sequentially for that client. All clients use the same store.

The store owns a map guarded by `sync.RWMutex`. The lock covers an entire command's data operation, including multi-key deletion. This is easy to reason about, but a global lock may become a bottleneck. Sharding is a later option if measurements justify it.

Values are immutable strings. The parser copies payload bytes into strings, so stored data never aliases a reused input buffer. A successful `SET` acknowledges only an in-memory update; there is no disk durability.

## Protocol boundary

Only RESP2 arrays of non-null bulk strings are accepted as requests. Inline commands, RESP3 negotiation, and other Redis commands are outside this phase. The parser bounds headers, argument counts, individual payloads, and total payload before allocating them.

Invalid framing closes the connection after an error because the parser cannot reliably find the next command boundary. Unknown commands and wrong argument counts have valid framing, so the server replies with an error and continues.

## Resource handling

The connection registry limits active handlers to 128. Excess connections close immediately. Read and write deadlines prevent unfinished commands and stalled readers from holding a handler indefinitely. Small buffered responses flush after each command; pipeline processing does not wait for another request to fill the buffer.

These bounds constrain active connection and request resources. They do not cap the accumulated keyspace. A memory budget and admission policy need a separate design; expiration alone will not guarantee protection from OOM.

Cancellation closes the listener and every registered connection, then waits for handlers to exit. Registration checks cancellation under the registry lock, preventing new connections from escaping shutdown.

## Evidence and limits

Local tests cover concurrent clients, fragmented and pipelined requests, binary data, missing versus empty values, malformed lengths, duplicate deletion, and cancellation with a partial request. Race testing checks the exercised synchronization paths; it is not a proof of correctness.

There are no measured latency, throughput, replication, or recovery results yet. Later phases will record workloads and hardware alongside benchmark results. Snapshots will need an explicit data-loss window, and replication will need an explicit acknowledgement and ordering policy.
