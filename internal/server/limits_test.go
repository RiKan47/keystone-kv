package server

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/RiKan47/keystone-kv/internal/store"
)

func TestConfiguredReadOnlyAndInfoStatus(t *testing.T) {
	s := store.New()
	s.Set("keep", "original")
	s.Set("delete-me", "original")
	wantStatus := map[string]any{"role": "follower", "ready": true, "connected": true, "sequence": float64(42)}
	addr, _, _ := startConfigured(t, s, true, func() any { return wantStatus })
	conn := dial(t, addr)
	reader := bufio.NewReader(conn)
	requests := command("SET", "keep", "changed") + command("DEL", "delete-me") + command("GET", "keep") + command("GET", "delete-me")
	if _, err := io.WriteString(conn, requests); err != nil {
		t.Fatal(err)
	}
	want := "-ERR replica is read-only\r\n-ERR replica is read-only\r\n$8\r\noriginal\r\n$8\r\noriginal\r\n"
	got := make([]byte, len(want))
	if _, err := io.ReadFull(reader, got); err != nil || string(got) != want {
		t.Fatalf("read-only commands: got %q, %v; want %q", got, err, want)
	}
	if _, err := io.WriteString(conn, command("INFO")); err != nil {
		t.Fatal(err)
	}
	status := readRESPBulk(t, reader)
	var gotStatus map[string]any
	if err := json.Unmarshal([]byte(status), &gotStatus); err != nil {
		t.Fatalf("INFO returned invalid JSON %q: %v", status, err)
	}
	if gotStatus["role"] != "follower" || gotStatus["ready"] != true || gotStatus["connected"] != true || gotStatus["sequence"] != float64(42) {
		t.Fatalf("unexpected INFO status: %#v", gotStatus)
	}
}

func TestConnectionLimitClosesExcessAndReusesReleasedSlot(t *testing.T) {
	addr, _, _ := startConfigured(t, store.New(), false, nil)
	clients := make([]net.Conn, 0, MaxConnections)
	defer func() {
		for _, conn := range clients {
			_ = conn.Close()
		}
	}()
	for i := range MaxConnections {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatalf("dial client %d: %v", i+1, err)
		}
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.WriteString(conn, command("PING")); err != nil {
			t.Fatalf("PING client %d: %v", i+1, err)
		}
		line, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil || line != "+PONG\r\n" {
			conn.Close()
			t.Fatalf("client %d was not acknowledged: %q, %v", i+1, line, err)
		}
		clients = append(clients, conn)
	}

	extra, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial excess client: %v", err)
	}
	_ = extra.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(extra, command("PING")); err != nil {
		t.Fatal(err)
	}
	if _, err := bufio.NewReader(extra).ReadByte(); err == nil {
		extra.Close()
		t.Fatal("129th connection remained open")
	} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		extra.Close()
		t.Fatalf("129th connection was not closed before deadline: %v", err)
	}
	_ = extra.Close()

	// A client admitted before the excess connection must remain usable.
	if _, err := io.WriteString(clients[MaxConnections-1], command("PING")); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(clients[MaxConnections-1]).ReadString('\n')
	if err != nil || line != "+PONG\r\n" {
		t.Fatalf("existing client stopped working: %q, %v", line, err)
	}
	_ = clients[0].Close()
	clients = clients[1:]
	waitForServer(t, "released connection slot", func() bool {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err != nil {
			return false
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(300 * time.Millisecond))
		_, writeErr := io.WriteString(conn, command("PING"))
		if writeErr != nil {
			return false
		}
		line, readErr := bufio.NewReader(conn).ReadString('\n')
		return readErr == nil && line == "+PONG\r\n"
	})
}

func startConfigured(t *testing.T, s *store.Store, readOnly bool, status func() any) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- NewConfigured(s, "", readOnly, status).Serve(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("configured server failed to stop")
		}
	})
	return listener.Addr().String(), cancel, done
}

func readRESPBulk(t *testing.T, reader *bufio.Reader) string {
	t.Helper()
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(line, "$") || !strings.HasSuffix(line, "\r\n") {
		t.Fatalf("expected RESP bulk length, got %q", line)
	}
	size, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(line, "$"), "\r\n"))
	if err != nil {
		t.Fatalf("invalid bulk length %q: %v", line, err)
	}
	data := make([]byte, size+2)
	if _, err := io.ReadFull(reader, data); err != nil {
		t.Fatal(err)
	}
	if string(data[size:]) != "\r\n" {
		t.Fatalf("invalid bulk terminator %q", data[size:])
	}
	return string(data[:size])
}

func waitForServer(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}
