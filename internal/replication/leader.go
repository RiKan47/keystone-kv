package replication

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/RiKan47/keystone-kv/internal/store"
)

const streamTimeout = 5 * time.Second

type Leader struct{ Store *store.Store }

// Serve owns its private listener and all streaming connections.
func (l *Leader) Serve(parent context.Context, listener net.Listener) error {
	ctx, cancel := context.WithCancel(parent)
	var mu sync.Mutex
	connections := make(map[net.Conn]bool)
	var workers sync.WaitGroup
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		listener.Close()
		mu.Lock()
		defer mu.Unlock()
		for conn := range connections {
			conn.Close()
		}
	}()
	defer func() { cancel(); <-done; workers.Wait() }()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		mu.Lock()
		if ctx.Err() != nil || len(connections) >= store.MaxSubscribers {
			mu.Unlock()
			conn.Close()
			continue
		}
		connections[conn] = true
		workers.Add(1)
		mu.Unlock()
		go func() {
			defer workers.Done()
			defer func() { conn.Close(); mu.Lock(); delete(connections, conn); mu.Unlock() }()
			l.stream(ctx, conn)
		}()
	}
}

func (l *Leader) stream(ctx context.Context, conn net.Conn) {
	records, sequence, sub, err := l.Store.Subscribe()
	if err != nil {
		return
	}
	defer sub.Close()
	data, err := store.EncodeSnapshot(records)
	if err != nil {
		return
	}
	send := func(f frame) error {
		if err := conn.SetWriteDeadline(time.Now().Add(streamTimeout)); err != nil {
			return err
		}
		return writeFrame(conn, f)
	}
	select {
	case <-sub.Done():
		return
	default:
	}
	if err := send(frame{kind: 'S', sequence: sequence, data: data}); err != nil {
		return
	}
	for {
		wait, cancel := context.WithTimeout(ctx, time.Second)
		change, err := sub.Next(wait)
		cancel()
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			if err := send(frame{kind: 'H', sequence: sequence}); err != nil {
				return
			}
			continue
		}
		if err != nil {
			return
		}
		f, err := changeFrame(change)
		if err != nil {
			return
		}
		if err := send(f); err != nil {
			return
		}
		sequence = change.Sequence
	}
}
