package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/RiKan47/keystone-kv/internal/resp"
	"github.com/RiKan47/keystone-kv/internal/store"
)

const (
	MaxConnections = 128
	IOTimeout      = 30 * time.Second
)

type Server struct {
	store *store.Store
}

func New(s *store.Store) *Server { return &Server{store: s} }

// Serve owns the listener. Cancellation closes both the listener and existing
// connections, then waits for their handlers. Excess connections are closed.
func (s *Server) Serve(parent context.Context, listener net.Listener) error {
	ctx, cancel := context.WithCancel(parent)
	var mu sync.Mutex
	connections := make(map[net.Conn]struct{})
	var workers sync.WaitGroup
	shutdownDone := make(chan struct{})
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
	switch strings.ToUpper(args[0]) {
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
	case "GET":
		if len(args) == 2 {
			value, exists := s.store.Get(args[1])
			return resp.Bulk(w, value, exists)
		}
	case "DEL":
		if len(args) >= 2 {
			return resp.Integer(w, s.store.Delete(args[1:]...))
		}
	default:
		return resp.Error(w, "unknown command")
	}
	return resp.Error(w, "wrong number of arguments")
}
