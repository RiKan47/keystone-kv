package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestSubscribeCapturesSnapshotAtChangeBoundary(t *testing.T) {
	s := New()
	s.Set("before", "snapshot")
	records, sequence, sub, err := s.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if sequence != 1 || len(records) != 1 || records[0].Key != "before" {
		t.Fatalf("snapshot boundary: records=%#v sequence=%d", records, sequence)
	}
	s.Set("after", "stream")
	change, err := sub.Next(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if change.Sequence != sequence+1 || change.Set == nil || change.Set.Key != "after" || change.Set.Value != "stream" {
		t.Fatalf("first change after snapshot: %#v", change)
	}
}

func TestSubscriptionOrdersSetDeleteAndKeepsAbsoluteTTL(t *testing.T) {
	clock := &testClock{}
	clock.milliseconds.Store(10_000)
	source := NewWithClock(clock.now)
	source.Set("remove", "old")
	initial, sequence, sub, err := source.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	follower := NewWithClock(clock.now)
	if err := follower.Install(initial, sequence); err != nil {
		t.Fatal(err)
	}
	if err := source.SetTTL("short", "expires", 2*time.Second); err != nil {
		t.Fatal(err)
	}
	source.Set("keep", "value")
	source.Delete("remove")
	for range 3 {
		change, err := sub.Next(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := follower.Apply(change); err != nil {
			t.Fatalf("apply sequence %d: %v", change.Sequence, err)
		}
	}
	if _, ok := follower.Get("remove"); ok {
		t.Fatal("delete was not replicated")
	}
	if got, ok := follower.Get("keep"); !ok || got != "value" {
		t.Fatalf("set was not replicated: %q/%v", got, ok)
	}
	clock.advance(time.Second)
	if got := follower.TTL("short"); got != time.Second {
		t.Fatalf("replicated TTL after one second: %v", got)
	}
	clock.advance(time.Second)
	if _, ok := follower.Get("short"); ok {
		t.Fatal("replicated absolute deadline was extended")
	}
}

func TestSubscriptionQueueOverflowDisconnectsWithoutBlockingWriters(t *testing.T) {
	t.Run("count", func(t *testing.T) {
		s := New()
		_, _, sub, err := s.Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		for i := range ChangeBuffer + 100 {
			s.Set(fmt.Sprint(i), "v")
		}
		select {
		case <-sub.Done():
		default:
			t.Fatal("count overflow did not close subscriber")
		}
		if s.Sequence() != ChangeBuffer+100 {
			t.Fatal("subscriber backpressure blocked or dropped store writes")
		}
	})
	t.Run("bytes", func(t *testing.T) {
		s := New()
		_, _, sub, err := s.Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		value := string(make([]byte, 1<<20))
		for i := range ChangeBufferBytes/(1<<20) + 2 {
			s.Set(fmt.Sprint(i), value)
		}
		select {
		case <-sub.Done():
		default:
			t.Fatal("byte overflow did not close subscriber")
		}
		if s.Sequence() != ChangeBufferBytes/(1<<20)+2 {
			t.Fatal("byte backpressure blocked or dropped store writes")
		}
	})
}

func TestSubscriptionCancellationCloseAndLimit(t *testing.T) {
	s := New()
	_, _, first, err := s.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := first.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Next with canceled context: %v", err)
	}
	for i := 1; i < MaxSubscribers; i++ {
		if _, _, _, err := s.Subscribe(); err != nil {
			t.Fatalf("subscriber %d: %v", i+1, err)
		}
	}
	if _, _, _, err := s.Subscribe(); err == nil {
		t.Fatal("subscriber limit was not enforced")
	}
	first.Close()
	select {
	case <-first.Done():
	default:
		t.Fatal("Close did not close Done")
	}
	if _, _, sub, err := s.Subscribe(); err != nil {
		t.Fatalf("closed subscriber did not release capacity: %v", err)
	} else {
		sub.Close()
	}
}

func TestApplyRejectsRepeatedAndGapWithoutChangingState(t *testing.T) {
	s := New()
	s.Set("seed", "snapshot")
	if err := s.Install([]Record{{Key: "seed", Value: "snapshot"}}, 5); err != nil {
		t.Fatal(err)
	}
	for _, sequence := range []uint64{5, 7} {
		change := Change{Sequence: sequence, Set: &Record{Key: "new", Value: "bad"}}
		if err := s.Apply(change); err == nil {
			t.Fatalf("accepted sequence %d", sequence)
		}
		if _, ok := s.Get("new"); ok || s.Sequence() != 5 {
			t.Fatalf("rejected sequence %d changed state", sequence)
		}
	}
	if err := s.Apply(Change{Sequence: 6, Set: &Record{Key: "new", Value: "good"}}); err != nil {
		t.Fatal(err)
	}
	if got, ok := s.Get("new"); !ok || got != "good" || s.Sequence() != 6 {
		t.Fatalf("valid next change not applied: %q/%v at %d", got, ok, s.Sequence())
	}
}
