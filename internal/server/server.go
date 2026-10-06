package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/RiKan47/keystone-kv/internal/resp"
	"github.com/RiKan47/keystone-kv/internal/store"
)

const (
	MaxConnections     = 128
	IOTimeout          = 30 * time.Second
	ExpirationInterval = 100 * time.Millisecond
	ExpirationBatch    = 128
)

type Server struct {
	store        *store.Store
	snapshotPath string
	readOnly     bool
	status       func() any
}

func New(s *store.Store) *Server { return &Server{store: s} }

func NewWithSnapshot(s *store.Store, path string) *Server {
	return &Server{store: s, snapshotPath: path}
}

func NewConfigured(s *store.Store, path string, readOnly bool, status func() any) *Server {
	return &Server{store: s, snapshotPath: path, readOnly: readOnly, status: status}
}

// Serve owns the listener. Cancellation closes both the listener and existing
// connections, then waits for their handlers. Excess connections are closed.
func (s *Server) Serve(parent context.Context, listener net.Listener) error {
	ctx, cancel := context.WithCancel(parent)
	var mu sync.Mutex
	connections := make(map[net.Conn]struct{})
	var workers sync.WaitGroup
	shutdownDone := make(chan struct{})
	expirationDone := make(chan struct{})
	go func() {
		defer close(expirationDone)
		s.expireLoop(ctx)
	}()
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		listener.Close()
		mu.Lock()
		defer mu.Unlock()
		for conn := range connections {
			conn.Close()
		}
	}()
	defer func() {
		cancel()
		<-shutdownDone
		<-expirationDone
		workers.Wait()
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		mu.Lock()
		if ctx.Err() != nil || len(connections) >= MaxConnections {
			mu.Unlock()
			conn.Close()
			continue
		}
		connections[conn] = struct{}{}
		workers.Add(1)
		mu.Unlock()
		go func() {
			defer workers.Done()
			defer func() {
				conn.Close()
				mu.Lock()
				delete(connections, conn)
				mu.Unlock()
			}()
			s.handle(conn)
		}()
	}
}

func (s *Server) expireLoop(ctx context.Context) {
	ticker := time.NewTicker(ExpirationInterval)
	defer ticker.Stop()
	s.expireOnTicks(ctx, ticker.C)
}

func (s *Server) expireOnTicks(ctx context.Context, ticks <-chan time.Time) {
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ticks:
			if !ok {
				return
			}
			s.store.Expire(ExpirationBatch)
		}
	}
}

func (s *Server) handle(conn net.Conn) {
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	for {
		if err := conn.SetReadDeadline(time.Now().Add(IOTimeout)); err != nil {
			return
		}
		args, err := resp.ReadCommand(r)
		if err := conn.SetWriteDeadline(time.Now().Add(IOTimeout)); err != nil {
			return
		}
		if err != nil {
			var netErr net.Error
			// Only a bare EOF means the stream ended between commands. A
			// wrapped EOF means a command began but its framing was truncated.
			if err != io.EOF && !(errors.As(err, &netErr) && netErr.Timeout()) {
				_ = resp.Error(w, "protocol error")
				_ = w.Flush()
			}
			return
		}
		if err := s.execute(w, args); err != nil {
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

func (s *Server) execute(w io.Writer, args []string) error {
	command := strings.ToUpper(args[0])
	if s.readOnly && (command == "SET" || command == "DEL") {
		return resp.Error(w, "replica is read-only")
	}
	switch command {
	case "PING":
		if len(args) == 1 {
			return resp.Simple(w, "PONG")
		}
		if len(args) == 2 {
			return resp.Bulk(w, args[1], true)
		}
	case "SET":
		if len(args) == 3 {
			s.store.Set(args[1], args[2])
			return resp.Simple(w, "OK")
		}
		if len(args) == 5 {
			unit := time.Duration(0)
			switch strings.ToUpper(args[3]) {
			case "EX":
				unit = time.Second
			case "PX":
				unit = time.Millisecond
			default:
				return resp.Error(w, "unsupported SET option")
			}
			n, err := strconv.ParseInt(args[4], 10, 64)
			const maxDuration = int64(1<<63 - 1)
			if err != nil || n <= 0 || n > maxDuration/int64(unit) {
				return resp.Error(w, "invalid expiration")
			}
			if err := s.store.SetTTL(args[1], args[2], time.Duration(n)*unit); err != nil {
				return resp.Error(w, "invalid expiration")
			}
			return resp.Simple(w, "OK")
		}
	case "GET":
		if len(args) == 2 {
			value, exists := s.store.Get(args[1])
			return resp.Bulk(w, value, exists)
		}
	case "DEL":
		if len(args) >= 2 {
			return resp.Integer(w, s.store.Delete(args[1:]...))
		}
	case "TTL", "PTTL":
		if len(args) == 2 {
			ttl := s.store.TTL(args[1])
			if ttl < 0 {
				return resp.Integer(w, int(ttl))
			}
			unit := time.Second
			if strings.EqualFold(args[0], "PTTL") {
				unit = time.Millisecond
			}
			return resp.Integer(w, int(ttl/unit))
		}
	case "SAVE":
		if len(args) == 1 {
			if s.snapshotPath == "" {
				return resp.Error(w, "snapshots are disabled")
			}
			if err := s.store.Save(s.snapshotPath); err != nil {
				return resp.Error(w, "snapshot save failed")
			}
			return resp.Simple(w, "OK")
		}
	case "INFO":
		if len(args) == 1 {
			var state any = map[string]any{"role": "standalone", "sequence": s.store.Sequence()}
			if s.status != nil {
				state = s.status()
			}
			data, err := json.Marshal(state)
			if err != nil {
				return resp.Error(w, "status unavailable")
			}
			return resp.Bulk(w, string(data), true)
		}
	default:
		return resp.Error(w, "unknown command")
	}
	return resp.Error(w, "wrong number of arguments")
}
