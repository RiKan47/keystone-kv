# Design decisions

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

## Expiration

Each entry has an optional deadline. `SET` without a duration clears it; `SET EX/PX` replaces it. A key is logically absent when `now >= deadline`, regardless of whether background cleanup has physically removed it. `DEL` counts only live entries.

`Get` keeps a shared-lock fast path for live entries. When it sees an expired entry, it releases the read lock, acquires the write lock, and rechecks the current entry and clock before deleting. That recheck prevents cleanup from deleting a newer value written during the lock transition.

Expiring entries also live in an indexed min-heap. Set, overwrite, and delete update the heap under the same store lock as the map. There is exactly one heap node per expiring entry; refreshing a hot key cannot grow an unbounded list of stale deadlines. These updates cost O(log E), where E is the number of expiring entries.

The server runs cleanup every 100 ms, removing at most 128 due entries per pass. It stops and joins the cleanup goroutine on server shutdown. Each pass holds the store write lock, so the batch size bounds the number of heap operations per pass, not an exact time budget. Cleanup may lag under a burst; command-level expiration still applies immediately.

Production uses `time.Now`, whose monotonic component supports relative deadlines within the running process. Tests inject a thread-safe clock and advance it explicitly; no wall-clock sleeps are needed to establish expiration boundaries. TTL/PTTL replies floor positive remaining durations to the requested unit and use Redis-style sentinel values for persistent and missing keys.
