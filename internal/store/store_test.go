package store

import (
	"fmt"
	"sync"
	"testing"
)

func TestConcurrentOperations(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprint(i)
			for range 100 {
				s.Set(key, "value")
				if value, ok := s.Get(key); !ok || value != "value" {
					t.Errorf("lost value for %s", key)
				}
				if n := s.Delete(key, key, "missing"); n != 1 {
					t.Errorf("deleted %d keys, want 1", n)
				}
			}
		}()
	}
	wg.Wait()
}

func TestEmptyValueAndOverwrite(t *testing.T) {
	s := New()
	if _, ok := s.Get(""); ok {
		t.Fatal("missing key exists")
	}
	s.Set("", "first")
	s.Set("", "")
	if value, ok := s.Get(""); !ok || value != "" {
		t.Fatal("empty value must differ from a missing key")
	}
}
