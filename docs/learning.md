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

For replication, Compose will let us run several server processes with separate identities and a shared network. We will add that topology when the replication protocol exists.

## Next phase: expiration

Expiration adds time-dependent state. Decide whether a key is expired while holding the appropriate lock, and avoid deleting a freshly overwritten value after inspecting an older one. Test with a controlled clock rather than sleeps. Define lazy expiration first, then add bounded background cleanup.
