package main

import (
	"bufio"
	"io"
	"net"
	"testing"
	"time"

	"github.com/RiKan47/keystone-kv/internal/resp"
)

func TestRunWorkerRejectsInvalidGETReplies(t *testing.T) {
	tests := []struct {
		name  string
		reply string
	}{
		{name: "wrong payload", reply: "$3\r\nbad\r\n"},
		{name: "malformed response", reply: "?not-resp\r\n"},
		{name: "server error", reply: "-ERR unavailable\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, serverDone := startFakeWorkerServer(t, func(conn net.Conn) {
				if _, err := resp.ReadCommand(bufio.NewReader(conn)); err != nil {
					return
				}
				_, _ = io.WriteString(conn, tt.reply)
			})

			wr := runWorker(workerConfig(addr, 250*time.Millisecond), 0, 1, "yes")
			if wr.err == nil {
				t.Fatal("runWorker accepted an invalid GET response")
			}
			if wr.completed != 0 || len(wr.latencies) != 0 {
				t.Fatalf("failed command recorded as success: completed=%d latencies=%d", wr.completed, len(wr.latencies))
			}
			waitServer(t, serverDone)
		})
	}
}

func TestRunWorkerTimesOutOnStalledResponse(t *testing.T) {
	addr, serverDone := startFakeWorkerServer(t, func(conn net.Conn) {
		if _, err := resp.ReadCommand(bufio.NewReader(conn)); err != nil {
			return
		}
		// Wait for runWorker's configured deadline to close the connection.
		_, _ = io.Copy(io.Discard, conn)
	})

	const timeout = 100 * time.Millisecond
	started := time.Now()
	wr := runWorker(workerConfig(addr, timeout), 0, 1, "yes")
	elapsed := time.Since(started)
	if wr.err == nil {
		t.Fatal("runWorker succeeded despite the server withholding its response")
	}
	if wr.completed != 0 || len(wr.latencies) != 0 {
		t.Fatalf("timed out command recorded as success: completed=%d latencies=%d", wr.completed, len(wr.latencies))
	}
	if elapsed < timeout/2 || elapsed > time.Second {
		t.Fatalf("worker returned after %s with timeout %s; want prompt timeout", elapsed, timeout)
	}
	waitServer(t, serverDone)
}

func workerConfig(addr string, timeout time.Duration) config {
	return config{
		Addr: addr, Clients: 1, Requests: 1, Keys: 1,
		ValueBytes: 3, WritePct: 0, Seed: 47, Timeout: timeout,
	}
}

func startFakeWorkerServer(t *testing.T, respond func(net.Conn)) (string, <-chan struct{}) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		respond(conn)
	}()
	return listener.Addr().String(), done
}

func waitServer(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("fake server did not finish")
	}
}
