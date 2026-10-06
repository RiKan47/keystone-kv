# Design decisions

## Ownership and concurrency

The server owns its listener and accepted connections. Each connection has one goroutine, one buffered reader, and one buffered writer. Commands execute sequentially for that client. All clients use the same store.

The store owns a map guarded by `sync.RWMutex`. The lock covers an entire command's data operation, including multi-key deletion. This is easy to reason about, but a global lock may become a bottleneck. Sharding is a later option if measurements justify it.

Values are immutable strings. The parser copies payload bytes into strings, so stored data never aliases a reused input buffer. A successful `SET` acknowledges an in-memory update; with snapshots enabled it is not durable until a later checkpoint includes it.

## Protocol boundary

Only RESP2 arrays of non-null bulk strings are accepted as requests. Inline commands, RESP3 negotiation, and other Redis commands are outside this phase. The parser bounds headers, argument counts, individual payloads, and total payload before allocating them.

Invalid framing closes the connection after an error because the parser cannot reliably find the next command boundary. Unknown commands and wrong argument counts have valid framing, so the server replies with an error and continues.

## Resource handling

The connection registry limits active handlers to 128. Excess connections close immediately. Read and write deadlines prevent unfinished commands and stalled readers from holding a handler indefinitely. Small buffered responses flush after each command; pipeline processing does not wait for another request to fill the buffer.

These bounds constrain active connection and request resources. They do not cap the accumulated keyspace. A memory budget and admission policy need a separate design; expiration alone will not guarantee protection from OOM.

Cancellation closes the listener and every registered connection, then waits for handlers to exit. Registration checks cancellation under the registry lock, preventing new connections from escaping shutdown.

## Evidence and limits

Local tests cover concurrent clients, fragmented and pipelined requests, binary data, missing versus empty values, malformed lengths, duplicate deletion, and cancellation with a partial request. Race testing checks the exercised synchronization paths; it is not a proof of correctness.

The [benchmark notes](benchmarks.md) record one local workload with three runs per client count. The [persistence walkthrough](persistence-output.txt) and replication demo show selected recovery paths. These results do not establish production capacity, general scaling behavior, durability, or a replication-lag bound.

## Expiration

Each entry has an optional deadline. `SET` without a duration clears it; `SET EX/PX` replaces it. A key is logically absent when `now >= deadline`, regardless of whether background cleanup has physically removed it. `DEL` counts only live entries.

`Get` keeps a shared-lock fast path for live entries. When it sees an expired entry, it releases the read lock, acquires the write lock, and rechecks the current entry and clock before deleting. That recheck prevents cleanup from deleting a newer value written during the lock transition.

Expiring entries also live in an indexed min-heap. Set, overwrite, and delete update the heap under the same store lock as the map. There is exactly one heap node per expiring entry; refreshing a hot key cannot grow an unbounded list of stale deadlines. These updates cost O(log E), where E is the number of expiring entries.

The server runs cleanup every 100 ms, removing at most 128 due entries per pass. It stops and joins the cleanup goroutine on server shutdown. Each pass holds the store write lock, so the batch size bounds the number of heap operations per pass, not an exact time budget. Cleanup may lag under a burst; command-level expiration still applies immediately.

Production uses `time.Now`, whose monotonic component supports relative deadlines within the running process. Tests inject a thread-safe clock and advance it explicitly; no wall-clock sleeps are needed to establish expiration boundaries. TTL/PTTL replies floor positive remaining durations to the requested unit and use Redis-style sentinel values for persistent and missing keys.

## Snapshots

Snapshots are opt-in through `-snapshot PATH`. Startup loads the file when it exists, and a configured path enables `SAVE` and a final save during graceful shutdown. Periodic saves default to every 30 seconds; `-snapshot-interval 0` disables only the periodic worker. A forced kill skips the shutdown save, so writes since the latest successful checkpoint may be lost. No zero-loss guarantee is made.

The versioned binary format sorts records, stores expiration as absolute deadlines, and appends a SHA-256 checksum. Loading checks the checksum and structure before replacing the live keyspace. Files and individual fields have size limits, with a 64 MiB maximum snapshot size. Downtime counts against TTL because a restored deadline is not renewed.

Saving captures a point-in-time record list under the store read lock, then sorts and encodes outside that lock. A separate save mutex serializes captures and installation so an older save cannot overwrite a newer one. Saving writes a temporary file in the destination directory, syncs and closes it, renames it over the target, then syncs the directory. Failures before rename leave the old file intact; a directory-sync error after rename leaves durability uncertain. Filesystem and hardware behavior still determine what reaches persistent storage.

## Replication

Replication is opt-in. A leader opens a private TCP endpoint with `-replication-addr`; a follower uses `-follow ADDRESS`. Those flags are mutually exclusive. The follower's client endpoint rejects `SET` and `DEL`, while reads remain available. `INFO` returns JSON with the role and sequence; follower status also reports `ready`, `connected`, and `last_error`.

The leader captures a snapshot and registers its change subscription under one store lock, so updates cannot fall between the snapshot and stream. It then sends ordered, binary, SHA-256-checked SET/DEL changes. A one-second heartbeat and five-second stream read/write deadlines detect a stalled connection. Followers reconnect after 250 ms and receive a full snapshot. That resync replaces the follower keyspace, including any divergent stale keys. While disconnected, a ready follower keeps serving its existing state, which may be stale.

Each subscriber is bounded to 128 queued changes and 8 MiB; at most 16 followers are accepted. A full queue disconnects that follower instead of blocking leader writes. Applying a change requires the next sequence number. The sequence identifies a source stream position, not a globally durable log position; a new full snapshot establishes the next follower baseline. Expiration uses absolute deadlines on both sides and assumes their clocks are synchronized.

Acknowledgements are local to the leader's in-memory command path. Followers do not acknowledge writes, and there is no quorum, write-ahead log, election, or automatic failover. No bound on replication lag is promised.
