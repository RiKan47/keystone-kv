package store

import (
	"container/heap"
	"context"
	"errors"
)

const MaxSubscribers = 16
const ChangeBuffer = 128
const ChangeBufferBytes = 8 << 20

var ErrResync = errors.New("replication subscription closed; resynchronize")

// Change belongs to one source stream. Exactly one of Set or Delete is present.
// Published changes and their slices must never be modified by consumers.
type Change struct {
	Sequence uint64
	Set      *Record
	Delete   []string
}

func (c Change) size() int {
	n := 64
	if c.Set != nil {
		n += len(c.Set.Key) + len(c.Set.Value)
	}
	for _, key := range c.Delete {
		n += len(key) + 16
	}
	return n
}

type Subscription struct {
	store       *Store
	queue       chan Change
	stopped     chan struct{}
	closed      bool
	queuedBytes int
}

// Subscribe captures state and registers the change stream under the same lock,
// so writes cannot fall between the snapshot and the first incremental update.
func (s *Store) Subscribe() ([]Record, uint64, *Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.subscribers) >= MaxSubscribers {
		return nil, 0, nil, errors.New("replication subscriber limit reached")
	}
	if s.subscribers == nil {
		s.subscribers = make(map[*Subscription]bool)
	}
	sub := &Subscription{store: s, queue: make(chan Change, ChangeBuffer), stopped: make(chan struct{})}
	s.subscribers[sub] = true
	return s.recordsLocked(), s.sequence, sub, nil
}

func (s *Store) publishLocked(change Change) {
	s.sequence++
	change.Sequence = s.sequence
	for sub := range s.subscribers {
		if sub.queuedBytes+change.size() > ChangeBufferBytes {
			s.closeLocked(sub)
			continue
		}
		select {
		case sub.queue <- change:
			sub.queuedBytes += change.size()
		default:
			s.closeLocked(sub)
		}
	}
}

func (s *Store) closeLocked(sub *Subscription) {
	if !sub.closed {
		sub.closed = true
		delete(s.subscribers, sub)
		close(sub.stopped)
	}
}

func (sub *Subscription) Close() {
	sub.store.mu.Lock()
	defer sub.store.mu.Unlock()
	sub.store.closeLocked(sub)
}

func (sub *Subscription) Done() <-chan struct{} { return sub.stopped }

func (sub *Subscription) Next(ctx context.Context) (Change, error) {
	select {
	case <-sub.stopped:
		return Change{}, ErrResync
	default:
	}
	select {
	case <-ctx.Done():
		return Change{}, ctx.Err()
	case <-sub.stopped:
		return Change{}, ErrResync
	case change := <-sub.queue:
		sub.store.mu.Lock()
		sub.queuedBytes -= change.size()
		sub.store.mu.Unlock()
		return change, nil
	}
}

func (s *Store) Sequence() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sequence
}

// Apply updates an already-installed replica stream. Sequence gaps or repeats
// are rejected without changing state, requiring a fresh snapshot handshake.
func (s *Store) Apply(change Change) error {
	if (change.Set == nil) == (change.Delete == nil) {
		return errors.New("invalid change type")
	}
	if change.Set != nil && (len(change.Set.Key) > maxFieldBytes || len(change.Set.Value) > maxFieldBytes) {
		return errors.New("change field exceeds limit")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if change.Sequence != s.sequence+1 {
		return errors.New("replication sequence gap")
	}
	if change.Set != nil {
		r := change.Set
		if old, ok := s.values[r.Key]; ok {
			s.remove(old)
		}
		e := &entry{key: r.Key, value: r.Value, expiresAt: r.ExpiresAt, index: -1}
		if !e.expired(s.now()) {
			s.values[r.Key] = e
			if !e.expiresAt.IsZero() {
				heap.Push(&s.expirations, e)
			}
		}
	} else {
		for _, key := range change.Delete {
			if e, ok := s.values[key]; ok {
				s.remove(e)
			}
		}
	}
	s.sequence = change.Sequence
	return nil
}
