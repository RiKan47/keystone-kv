package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RiKan47/keystone-kv/internal/store"
)

func start(t *testing.T) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- New(store.New()).Serve(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("server failed to stop")
		}
	})
	return listener.Addr().String(), cancel, done
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func command(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	return b.String()
}

func TestPipelineAndCommandErrors(t *testing.T) {
	addr, _, _ := start(t)
	conn := dial(t, addr)
	requests := [][]string{
		{"ping"}, {"SET", "k", "a\x00\r\n"}, {"GET", "k"},
		{"SET", "empty", ""}, {"GET", "empty"}, {"DEL", "k", "k", "missing"},
		{"GET", "k"}, {"SET", "k"}, {"UNKNOWN"}, {"PING", "hello"}, {"PING"},
	}
	var wire strings.Builder
	for _, args := range requests {
		wire.WriteString(command(args...))
	}
	if _, err := io.WriteString(conn, wire.String()); err != nil {
		t.Fatal(err)
	}
	want := "+PONG\r\n+OK\r\n$4\r\na\x00\r\n\r\n+OK\r\n$0\r\n\r\n:1\r\n$-1\r\n-ERR wrong number of arguments\r\n-ERR unknown command\r\n$5\r\nhello\r\n+PONG\r\n"
	got := make([]byte, len(want))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestFragmentedRequestAndMalformedStream(t *testing.T) {
	addr, _, _ := start(t)
	conn := dial(t, addr)
	for _, b := range []byte(command("PING")) {
		if _, err := conn.Write([]byte{b}); err != nil {
			t.Fatal(err)
		}
	}
	r := bufio.NewReader(conn)
	if line, err := r.ReadString('\n'); err != nil || line != "+PONG\r\n" {
		t.Fatalf("fragmented request: %q, %v", line, err)
	}
	if _, err := io.WriteString(conn, "*1\r\n$1048577\r\n"); err != nil {
		t.Fatal(err)
	}
	if line, err := r.ReadString('\n'); err != nil || line != "-ERR protocol error\r\n" {
		t.Fatalf("protocol error: %q, %v", line, err)
	}
	if _, err := r.ReadByte(); err != io.EOF {
		t.Fatalf("expected connection close, got %v", err)
	}
}

func TestConcurrentClients(t *testing.T) {
	addr, _, _ := start(t)
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			key := fmt.Sprint(i)
			if _, err := io.WriteString(conn, command("SET", key, "v")+command("GET", key)); err != nil {
				t.Error(err)
				return
			}
			want := "+OK\r\n$1\r\nv\r\n"
			got := make([]byte, len(want))
			if _, err := io.ReadFull(conn, got); err != nil || string(got) != want {
				t.Errorf("client %d: %q, %v", i, got, err)
			}
		}()
	}
	wg.Wait()
}

func TestShutdownClosesPartialRequests(t *testing.T) {
	addr, cancel, _ := start(t)
	conn := dial(t, addr)
	// Confirm acceptance before leaving the next request unfinished.
	if _, err := io.WriteString(conn, command("PING")); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(conn)
	if _, err := r.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "*1\r\n$100\r\npartial"); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := r.ReadByte(); err == nil {
		t.Fatal("connection remained open")
	}
}

func TestHalfClosedTruncatedRequestGetsError(t *testing.T) {
	addr, _, _ := start(t)
	conn := dial(t, addr)
	if _, err := io.WriteString(conn, "*1\r\n"); err != nil {
		t.Fatal(err)
	}
	// A TCP half-close finishes the request stream but still permits a reply.
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil || line != "-ERR protocol error\r\n" {
		t.Fatalf("got %q, %v; want protocol error", line, err)
	}
}
