package store

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testClock struct{ milliseconds atomic.Int64 }

func (c *testClock) now() time.Time {
	return time.Unix(0, c.milliseconds.Load()*int64(time.Millisecond))
}
func (c *testClock) advance(d time.Duration) {
	c.milliseconds.Add(int64(d / time.Millisecond))
}

func TestExpirationBoundaryAndDeleteCount(t *testing.T) {
	c := &testClock{}
	s := NewWithClock(c.now)
	for _, key := range []string{"read", "delete", "ttl"} {
		if err := s.SetTTL(key, "v", time.Second); err != nil {
			t.Fatal(err)
		}
	}
	c.advance(999 * time.Millisecond)
	if value, ok := s.Get("read"); !ok || value != "v" {
		t.Fatal("key expired too early")
	}
	if ttl := s.TTL("read"); ttl != time.Millisecond {
		t.Fatalf("TTL: %v", ttl)
	}
	c.advance(time.Millisecond)
	if _, ok := s.Get("read"); ok {
		t.Fatal("key visible at its deadline")
	}
	if n := s.Delete("delete", "delete"); n != 0 {
		t.Fatalf("expired key counted as deleted: %d", n)
	}
	if ttl := s.TTL("ttl"); ttl != MissingTTL {
		t.Fatalf("expired TTL: %v", ttl)
	}
	if len(s.values) != 0 || len(s.expirations) != 0 {
		t.Fatal("lazy expiry left entries behind")
	}
}

func TestOverwriteRemovesOrRenewsDeadline(t *testing.T) {
	c := &testClock{}
	s := NewWithClock(c.now)
	if err := s.SetTTL("permanent", "old", time.Second); err != nil {
		t.Fatal(err)
	}
	s.Set("permanent", "new")
	if s.TTL("permanent") != PersistentTTL {
		t.Fatal("plain SET retained expiration")
	}
	if err := s.SetTTL("renewed", "old", time.Second); err != nil {
		t.Fatal(err)
	}
	c.advance(500 * time.Millisecond)
	if err := s.SetTTL("renewed", "new", 2*time.Second); err != nil {
		t.Fatal(err)
	}
	c.advance(500 * time.Millisecond)
	if n := s.Expire(128); n != 0 {
		t.Fatalf("removed renewed key: %d", n)
	}
	for _, key := range []string{"permanent", "renewed"} {
		if value, ok := s.Get(key); !ok || value != "new" {
			t.Fatalf("lost %s", key)
		}
	}
	c.advance(1500 * time.Millisecond)
	if n := s.Expire(128); n != 1 {
		t.Fatalf("cleanup: %d", n)
	}
	if _, ok := s.Get("permanent"); !ok {
		t.Fatal("permanent key removed")
	}
}

func TestCleanupBatchAndEarliestDeadline(t *testing.T) {
	c := &testClock{}
	s := NewWithClock(c.now)
	// Insert late keys first so insertion order cannot substitute for deadline order.
	for i := range 5 {
		if err := s.SetTTL(fmt.Sprint(i), "v", time.Duration(5-i)*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	s.Set("permanent", "v")
	c.advance(3 * time.Second)
	if n := s.Expire(0); n != 0 {
		t.Fatal("zero budget performed cleanup")
	}
	if n := s.Expire(2); n != 2 {
		t.Fatalf("first batch: %d", n)
	}
	if len(s.values) != 4 || len(s.expirations) != 3 {
		t.Fatal("batch limit not respected")
	}
	if n := s.Expire(2); n != 1 {
		t.Fatalf("second batch: %d", n)
	}
	if len(s.values) != 3 || len(s.expirations) != 2 {
		t.Fatal("live entries removed")
	}
}

func TestRepeatedRefreshDoesNotAccumulateTimers(t *testing.T) {
	c := &testClock{}
	s := NewWithClock(c.now)
	for i := range 1000 {
		if err := s.SetTTL("key", "v", time.Duration(i+1)*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.expirations) != 1 {
		t.Fatalf("retained %d timers", len(s.expirations))
	}
	s.Delete("key")
	if len(s.expirations) != 0 {
		t.Fatal("delete retained a timer")
	}
}

func TestInvalidTTLDoesNotChangeValue(t *testing.T) {
	s := New()
	s.Set("key", "original")
	for _, ttl := range []time.Duration{0, -1} {
		if err := s.SetTTL("key", "changed", ttl); err != ErrInvalidTTL {
			t.Fatalf("invalid TTL: %v", err)
		}
	}
	if value, ok := s.Get("key"); !ok || value != "original" {
		t.Fatal("invalid TTL changed key")
	}
}

func TestConcurrentRefreshReadAndCleanup(t *testing.T) {
	c := &testClock{}
	s := NewWithClock(c.now)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 500 {
				if err := s.SetTTL("shared", "fresh", time.Second); err != nil {
					t.Error(err)
				}
				s.Get("shared")
				s.TTL("shared")
				if i%2 == 0 {
					c.advance(time.Millisecond)
				}
				s.Expire(2)
			}
		}()
	}
	wg.Wait()
	s.Set("shared", "final")
	c.advance(time.Hour)
	s.Expire(128)
	if value, ok := s.Get("shared"); !ok || value != "final" {
		t.Fatal("stale deadline removed latest value")
	}
	if len(s.expirations) != 0 {
		t.Fatal("overwrite retained timer")
	}
}

func TestExpirationAgainstReferenceModel(t *testing.T) {
	c := &testClock{}
	s := NewWithClock(c.now)
	type reference struct {
		value     string
		expiresAt time.Time
	}
	model := make(map[string]reference)
	rng := rand.New(rand.NewSource(47))
	for step := range 2000 {
		key := fmt.Sprint(rng.Intn(16))
		value := fmt.Sprint(step)
		switch rng.Intn(5) {
		case 0:
			s.Set(key, value)
			model[key] = reference{value: value}
		case 1:
			ttl := time.Duration(1+rng.Intn(100)) * time.Millisecond
			if err := s.SetTTL(key, value, ttl); err != nil {
				t.Fatal(err)
			}
			model[key] = reference{value: value, expiresAt: c.now().Add(ttl)}
		case 2:
			s.Delete(key)
			delete(model, key)
		case 3:
			c.advance(time.Duration(rng.Intn(20)) * time.Millisecond)
		case 4:
			s.Expire(1 + rng.Intn(4))
		}
		for i := range 16 {
			key := fmt.Sprint(i)
			want, exists := model[key]
			if exists && !want.expiresAt.IsZero() && !c.now().Before(want.expiresAt) {
				delete(model, key)
				exists = false
			}
			value, ok := s.Get(key)
			if ok != exists || (ok && value != want.value) {
				t.Fatalf("step %d key %s: got %q/%v, want %q/%v", step, key, value, ok, want.value, exists)
			}
		}
		checkHeap(t, s)
	}
}

func checkHeap(t *testing.T, s *Store) {
	t.Helper()
	expiring := 0
	for _, e := range s.values {
		if !e.expiresAt.IsZero() {
			expiring++
		}
	}
	if expiring != len(s.expirations) {
		t.Fatal("timer count differs from expiring key count")
	}
	for i, e := range s.expirations {
		if e.index != i || s.values[e.key] != e {
			t.Fatal("heap points to stale entry")
		}
		if i > 0 && e.expiresAt.Before(s.expirations[(i-1)/2].expiresAt) {
			t.Fatal("heap order broken")
		}
	}
}
