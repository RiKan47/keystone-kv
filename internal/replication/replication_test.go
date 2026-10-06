package replication

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/RiKan47/keystone-kv/internal/store"
)

func TestLeaderFollowerCatchupAndReconnectReplacesState(t *testing.T) {
	address := "127.0.0.1:0"
	leaderStore := store.New()
	leaderStore.Set("stale", "old")
	leaderStore.Set("base", "first")
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	address = listener.Addr().String()
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- (&Leader{Store: leaderStore}).Serve(leaderCtx, listener) }()
	var stopLeaderOnce sync.Once
	stopLeader := func() error {
		var err error
		stopLeaderOnce.Do(func() {
			cancelLeader()
			select {
			case err = <-leaderDone:
			case <-time.After(3 * time.Second):
				err = errors.New("leader did not stop")
			}
		})
		return err
	}
	followerStore := store.New()
	follower := &Follower{Store: followerStore}
	followerCtx, cancelFollower := context.WithCancel(context.Background())
	followerDone := make(chan struct{})
	go func() { defer close(followerDone); follower.Run(followerCtx, address) }()
	var stopFollowerOnce sync.Once
	stopFollower := func() error {
		var err error
		stopFollowerOnce.Do(func() {
			cancelFollower()
			select {
			case <-followerDone:
			case <-time.After(3 * time.Second):
				err = errors.New("follower did not stop")
			}
		})
		return err
	}
	t.Cleanup(func() {
		if err := stopFollower(); err != nil {
			t.Error(err)
		}
		if err := stopLeader(); err != nil {
			t.Error(err)
		}
	})

	waitFor(t, "initial replication", func() bool {
		return follower.Status().Connected && follower.Status().Sequence == 2 && hasValue(followerStore, "base", "first") && hasValue(followerStore, "stale", "old")
	})
	leaderStore.Set("base", "updated")
	leaderStore.Set("added", "live")
	leaderStore.Delete("stale")
	waitFor(t, "change catchup", func() bool {
		return follower.Status().Connected && hasValue(followerStore, "base", "updated") && hasValue(followerStore, "added", "live") && missing(followerStore, "stale")
	})

	if err := stopLeader(); err != nil {
		t.Fatalf("stop leader: %v", err)
	}
	waitFor(t, "follower disconnect", func() bool { return !follower.Status().Connected })

	newLeaderStore := store.New()
	newLeaderStore.Set("base", "restarted")
	newLeaderStore.Set("fresh", "new generation")
	newListener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	newLeaderCtx, cancelNewLeader := context.WithCancel(context.Background())
	newLeaderDone := make(chan error, 1)
	go func() { newLeaderDone <- (&Leader{Store: newLeaderStore}).Serve(newLeaderCtx, newListener) }()
	var stopNewLeaderOnce sync.Once
	stopNewLeader := func() error {
		var err error
		stopNewLeaderOnce.Do(func() {
			cancelNewLeader()
			select {
			case err = <-newLeaderDone:
			case <-time.After(3 * time.Second):
				err = errors.New("restarted leader did not stop")
			}
		})
		return err
	}
	t.Cleanup(func() {
		if err := stopNewLeader(); err != nil {
			t.Error(err)
		}
	})
	waitFor(t, "reconnect snapshot replacement", func() bool {
		return follower.Status().Connected && hasValue(followerStore, "base", "restarted") && hasValue(followerStore, "fresh", "new generation") && missing(followerStore, "added") && missing(followerStore, "stale")
	})
	if err := stopFollower(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicationFramesRejectInvalidAndOversizedInput(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind byte
		size uint32
	}{
		{name: "unknown kind", kind: 'X'},
		{name: "oversized change", kind: 'U', size: maxChangeBytes + 1},
		{name: "oversized snapshot", kind: 'S', size: store.MaxSnapshotBytes + 1},
		{name: "heartbeat payload", kind: 'H', size: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var header [13]byte
			header[0] = tc.kind
			binary.BigEndian.PutUint32(header[9:], tc.size)
			if _, err := readFrame(bytes.NewReader(header[:])); err == nil {
				t.Fatal("readFrame accepted invalid header")
			}
		})
	}
	if _, err := readFrame(bytes.NewReader([]byte{1, 2, 3})); err == nil {
		t.Fatal("readFrame accepted truncated header")
	}
}

func TestChangeFrameRoundTripAndRejectsInvalidSetDelete(t *testing.T) {
	set := store.Change{Sequence: 9, Set: &store.Record{Key: "k", Value: "v"}}
	f, err := changeFrame(set)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := frameChange(f)
	if err != nil || decoded.Sequence != set.Sequence || decoded.Set == nil || *decoded.Set != *set.Set {
		t.Fatalf("SET round trip: %#v, %v", decoded, err)
	}
	del := store.Change{Sequence: 10, Delete: []string{"a", "a", "b"}}
	f, err = changeFrame(del)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err = frameChange(f)
	if err != nil || decoded.Sequence != del.Sequence || len(decoded.Delete) != 2 {
		t.Fatalf("DEL round trip: %#v, %v", decoded, err)
	}
	if _, err := frameChange(frame{kind: 'U', data: mustSnapshot(t, nil)}); err == nil {
		t.Fatal("accepted SET with no record")
	}
	if _, err := frameChange(frame{kind: 'D', data: mustSnapshot(t, []store.Record{{Key: "k", Value: "not empty"}})}); err == nil {
		t.Fatal("accepted DEL record with a value")
	}
}

func TestSnapshotChangeHandoffConvergesAfterConcurrentWrites(t *testing.T) {
	leaderStore := store.New()
	for i := range 3000 {
		leaderStore.Set(fmt.Sprintf("seed-%04d", i), "snapshot-value-"+fmt.Sprint(i))
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- (&Leader{Store: leaderStore}).Serve(leaderCtx, listener) }()
	followerStore := store.New()
	follower := &Follower{Store: followerStore}
	followerCtx, cancelFollower := context.WithCancel(context.Background())
	followerDone := make(chan struct{})
	go func() { defer close(followerDone); follower.Run(followerCtx, listener.Addr().String()) }()
	t.Cleanup(func() {
		cancelFollower()
		select {
		case <-followerDone:
		case <-time.After(3 * time.Second):
			t.Error("follower did not stop")
		}
		cancelLeader()
		select {
		case err := <-leaderDone:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("leader did not stop")
		}
	})

	startWriters := make(chan struct{})
	var writers sync.WaitGroup
	for worker := range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			<-startWriters
			for i := range 100 {
				key := fmt.Sprintf("worker-%d-%03d", worker, i)
				leaderStore.Set(key, fmt.Sprintf("value-%d", i))
				if i%3 == 0 {
					leaderStore.Delete(key)
				}
			}
		}()
	}
	close(startWriters)
	writers.Wait()
	leaderStore.Set("quiescent-checkpoint", "final")
	leaderStore.Delete("seed-0000")
	want := leaderStore.Records()
	waitFor(t, "follower final checkpoint", func() bool {
		return follower.Status().Connected && recordsEqual(followerStore.Records(), want)
	})
}

func recordsEqual(a, b []store.Record) bool {
	sort.Slice(a, func(i, j int) bool { return a[i].Key < a[j].Key })
	sort.Slice(b, func(i, j int) bool { return b[i].Key < b[j].Key })
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func mustSnapshot(t *testing.T, records []store.Record) []byte {
	t.Helper()
	data, err := store.EncodeSnapshot(records)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func hasValue(s *store.Store, key, want string) bool {
	got, ok := s.Get(key)
	return ok && got == want
}

func missing(s *store.Store, key string) bool {
	_, ok := s.Get(key)
	return !ok
}

func waitFor(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}
