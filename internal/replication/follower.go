package replication

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/RiKan47/keystone-kv/internal/store"
)

type Status struct {
	Ready     bool   `json:"ready"`
	Connected bool   `json:"connected"`
	Sequence  uint64 `json:"sequence"`
	LastError string `json:"last_error,omitempty"`
}

type Follower struct {
	Store  *store.Store
	mu     sync.Mutex
	status Status
}

func (f *Follower) Status() Status {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.status
	s.Sequence = f.Store.Sequence()
	return s
}

// Run reconnects with a full snapshot after any connection or sequence failure.
// Existing data remains readable (and potentially stale) while disconnected.
func (f *Follower) Run(ctx context.Context, address string) {
	for ctx.Err() == nil {
		err := f.follow(ctx, address)
		f.mu.Lock()
		f.status.Connected = false
		if err != nil {
			f.status.LastError = err.Error()
		}
		f.mu.Unlock()
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (f *Follower) follow(ctx context.Context, address string) error {
	dialer := net.Dialer{Timeout: 2 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	receive := func() (frame, error) {
		if err := conn.SetReadDeadline(time.Now().Add(streamTimeout)); err != nil {
			return frame{}, err
		}
		return readFrame(conn)
	}
	initial, err := receive()
	if err != nil {
		return err
	}
	if initial.kind != 'S' {
		return errors.New("expected initial snapshot")
	}
	records, err := store.DecodeSnapshot(initial.data)
	if err != nil {
		return err
	}
	if err := f.Store.Install(records, initial.sequence); err != nil {
		return err
	}
	f.mu.Lock()
	f.status.Ready = true
	f.status.Connected = true
	f.status.LastError = ""
	f.mu.Unlock()
	for {
		message, err := receive()
		if err != nil {
			return err
		}
		if message.kind == 'H' {
			if message.sequence != f.Store.Sequence() {
				return errors.New("heartbeat sequence mismatch")
			}
			continue
		}
		change, err := frameChange(message)
		if err != nil {
			return err
		}
		if err := f.Store.Apply(change); err != nil {
			return err
		}
	}
}
