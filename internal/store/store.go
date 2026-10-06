// Package store owns the in-memory keyspace. Each operation is atomic.
package store

import (
	"container/heap"
	"errors"
	"sync"
	"time"
)

const (
	MissingTTL    time.Duration = -2
	PersistentTTL time.Duration = -1
)

var ErrInvalidTTL = errors.New("expiration must be positive")

type entry struct {
	key       string
	value     string
	expiresAt time.Time
	index     int
}

func (e *entry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && !now.Before(e.expiresAt)
}

type Store struct {
	saveMu      sync.Mutex
	mu          sync.RWMutex
	values      map[string]*entry
	expirations expirationHeap
	now         func() time.Time
	sequence    uint64
	subscribers map[*Subscription]bool
}

func New() *Store {
	return NewWithClock(time.Now)
}

// NewWithClock allows deterministic expiration tests. The clock must be safe
// to call concurrently and must not call back into the store.
func NewWithClock(now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	return &Store{values: make(map[string]*entry), now: now}
}

// Set replaces a value and removes any existing expiration.
func (s *Store) Set(key, value string) {
	s.set(key, value, 0)
}

func (s *Store) SetTTL(key, value string, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	s.set(key, value, ttl)
	return nil
}

func (s *Store) set(key, value string, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.values[key]; ok {
		s.remove(old)
	}
	e := &entry{key: key, value: value, index: -1}
	if ttl > 0 {
		e.expiresAt = s.now().Add(ttl)
		heap.Push(&s.expirations, e)
	}
	s.values[key] = e
	r := Record{Key: key, Value: value, ExpiresAt: e.expiresAt}
	s.publishLocked(Change{Set: &r})
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	e, ok := s.values[key]
	if !ok {
		s.mu.RUnlock()
		return "", false
	}
	if !e.expired(s.now()) {
		value := e.value
		s.mu.RUnlock()
		return value, true
	}
	s.mu.RUnlock()

	// Recheck after acquiring the write lock: SET may have replaced or
	// renewed this key while the read lock was released.
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok = s.values[key]
	if !ok {
		return "", false
	}
	if e.expired(s.now()) {
		s.remove(e)
		return "", false
	}
	return e.value, true
}

// Delete counts existing keys once, including when a key is repeated.
func (s *Store) Delete(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	deleted := 0
	now := s.now()
	for _, key := range keys {
		if e, ok := s.values[key]; ok {
			if !e.expired(now) {
				deleted++
			}
			s.remove(e)
		}
	}
	if len(keys) > 0 {
		s.publishLocked(Change{Delete: append([]string(nil), keys...)})
	}
	return deleted
}

// TTL returns the remaining lifetime, PersistentTTL for a key with no
// expiration, or MissingTTL for a missing/expired key.
func (s *Store) TTL(key string) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.values[key]
	if !ok {
		return MissingTTL
	}
	now := s.now()
	if e.expired(now) {
		s.remove(e)
		return MissingTTL
	}
	if e.expiresAt.IsZero() {
		return PersistentTTL
	}
	return e.expiresAt.Sub(now)
}

// Expire removes at most limit expired keys, ordered by deadline. Its work is
// bounded by the batch size rather than the size of the whole keyspace.
func (s *Store) Expire(limit int) int {
	if limit <= 0 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	removed := 0
	for removed < limit && len(s.expirations) > 0 {
		e := s.expirations[0]
		if !e.expired(now) {
			break
		}
		s.remove(e)
		removed++
	}
	return removed
}

// remove requires the write lock. Every expiring key has exactly one heap node.
func (s *Store) remove(e *entry) {
	if e.index >= 0 {
		heap.Remove(&s.expirations, e.index)
	}
	delete(s.values, e.key)
}
