package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func FuzzDecodeSnapshot(f *testing.F) {
	for _, records := range [][]Record{
		{},
		{{Key: "", Value: "\x00\xff"}, {Key: "expiring", Value: "v", ExpiresAt: time.Unix(123, 456).UTC()}},
	} {
		data, err := EncodeSnapshot(records)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data[:len(data)-sha256.Size])
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		if len(payload) > 1<<20 {
			t.Skip()
		}
		// Recompute the checksum to exercise structural validation, rather
		// than rejecting almost every mutation at the checksum boundary.
		sum := sha256.Sum256(payload)
		data := append(append([]byte(nil), payload...), sum[:]...)
		records, err := DecodeSnapshot(data)
		if err != nil {
			return
		}
		encoded, err := EncodeSnapshot(records)
		if err != nil {
			t.Fatalf("valid decoded records could not encode: %v", err)
		}
		decoded, err := DecodeSnapshot(encoded)
		if err != nil || len(records) != len(decoded) {
			t.Fatalf("round-trip failed: %v", err)
		}
		byKey := make(map[string]Record, len(records))
		for _, r := range records {
			byKey[r.Key] = r
		}
		for _, r := range decoded {
			original, ok := byKey[r.Key]
			if !ok || original.Value != r.Value || !original.ExpiresAt.Equal(r.ExpiresAt) {
				t.Fatalf("record changed during round-trip: %#v", r)
			}
		}
	})
}

func TestSnapshotRoundTripBinaryAndEmptyValues(t *testing.T) {
	want := []Record{
		{Key: "", Value: "empty key"},
		{Key: "\x00\xffkey", Value: "\x00\xff\x80"},
		{Key: "empty", Value: ""},
	}
	data, err := EncodeSnapshot(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeSnapshot(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("record %d: got %#v, want %#v", i, got[i], want[i])
		}
	}
}

func TestSnapshotLoadCountsDowntimeTowardTTL(t *testing.T) {
	clock := &testClock{}
	clock.milliseconds.Store(1_000)
	source := NewWithClock(clock.now)
	source.Set("persistent", "p")
	if err := source.SetTTL("expires during downtime", "short", time.Second); err != nil {
		t.Fatal(err)
	}
	if err := source.SetTTL("still alive", "long", 3*time.Second); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "snapshot")
	if err := source.Save(path); err != nil {
		t.Fatal(err)
	}
	clock.advance(1500 * time.Millisecond)
	restored := NewWithClock(clock.now)
	if err := restored.Load(path); err != nil {
		t.Fatal(err)
	}
	if _, ok := restored.Get("expires during downtime"); ok {
		t.Fatal("key whose deadline passed during downtime was restored")
	}
	for key, value := range map[string]string{"persistent": "p", "still alive": "long"} {
		if got, ok := restored.Get(key); !ok || got != value {
			t.Fatalf("%q: got %q/%v, want %q/true", key, got, ok, value)
		}
	}
	if got := restored.TTL("still alive"); got != 1500*time.Millisecond {
		t.Fatalf("remaining TTL: %v, want 1.5s", got)
	}
}

func TestDecodeSnapshotRejectsCorruptAndMalformedData(t *testing.T) {
	base, err := EncodeSnapshot([]Record{{Key: "key", Value: "value"}})
	if err != nil {
		t.Fatal(err)
	}
	withChecksum := func(payload []byte) []byte {
		out := append([]byte(nil), payload...)
		sum := sha256.Sum256(out)
		return append(out, sum[:]...)
	}
	version := append([]byte(nil), base[:len(base)-sha256.Size]...)
	version[7]++
	badLength := append([]byte(nil), base[:len(base)-sha256.Size]...)
	// The first field length follows the eight-byte magic and four-byte count.
	binary.BigEndian.PutUint32(badLength[12:16], maxFieldBytes+1)
	truncatedField := append([]byte(nil), base[:len(base)-sha256.Size]...)
	binary.BigEndian.PutUint32(truncatedField[12:16], uint32(len(base)))
	truncatedEntry := append([]byte(nil), base[:len(base)-sha256.Size-1]...)
	corruptChecksum := append([]byte(nil), base...)
	corruptChecksum[len(corruptChecksum)-1] ^= 0xff

	cases := []struct {
		name string
		data []byte
	}{
		{"checksum", corruptChecksum},
		{"truncated file", base[:len(base)-1]},
		{"unsupported version", withChecksum(version)},
		{"oversized field", withChecksum(badLength)},
		{"truncated field", withChecksum(truncatedField)},
		{"truncated entry", withChecksum(truncatedEntry)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if records, err := DecodeSnapshot(tc.data); err == nil {
				t.Fatalf("accepted malformed snapshot: %#v", records)
			}
		})
	}
}

func TestSnapshotLoadFailureLeavesStoreIntact(t *testing.T) {
	s := New()
	s.Set("kept", "original")
	s.Set("also kept", "value")
	path := filepath.Join(t.TempDir(), "bad.snapshot")
	if err := os.WriteFile(path, []byte("not a snapshot"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.Load(path); err == nil {
		t.Fatal("Load accepted invalid snapshot")
	}
	for key, want := range map[string]string{"kept": "original", "also kept": "value"} {
		if got, ok := s.Get(key); !ok || got != want {
			t.Fatalf("%q changed after failed load: got %q/%v", key, got, ok)
		}
	}
}

func TestSnapshotFailedSavePreservesPriorFileAndCleansTemporaryFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot")
	prior := []byte("prior snapshot contents")
	if err := os.WriteFile(path, prior, 0600); err != nil {
		t.Fatal(err)
	}
	s := New()
	s.Set("too large", string(bytes.Repeat([]byte{'x'}, maxFieldBytes+1)))
	if err := s.Save(path); err == nil {
		t.Fatal("Save accepted a field above the snapshot limit")
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, prior) {
		t.Fatalf("prior file changed: got %q", got)
	}
	assertNoSnapshotTemps(t, dir)
}

func TestSnapshotSaveCleansTemporaryFileAfterFilesystemFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot-dir")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	s := New()
	s.Set("key", "value")
	if err := s.Save(path); err == nil {
		t.Fatal("Save unexpectedly replaced a directory")
	}
	assertNoSnapshotTemps(t, dir)
}

func TestConcurrentSnapshotSaveReadAndWrite(t *testing.T) {
	s := New()
	s.Set("counter", "0")
	path := filepath.Join(t.TempDir(), "snapshot")
	var wg sync.WaitGroup
	writeDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(writeDone)
		for i := range 400 {
			s.Set("counter", fmt.Sprint(i))
			if i%7 == 0 {
				s.Set("other", fmt.Sprint(i))
			} else {
				s.Delete("other")
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 120 {
			if err := s.Save(path); err != nil {
				t.Errorf("Save: %v", err)
				return
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Errorf("ReadFile: %v", err)
				return
			}
			records, err := DecodeSnapshot(data)
			if err != nil {
				t.Errorf("snapshot was not valid: %v", err)
				return
			}
			if len(records) == 0 {
				t.Errorf("unexpected empty snapshot")
				return
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-writeDone:
				return
			default:
				s.Get("counter")
				s.Records()
			}
		}
	}()
	wg.Wait()
	if err := s.Save(path); err != nil {
		t.Fatal(err)
	}
	if err := New().Load(path); err != nil {
		t.Fatalf("Load final snapshot: %v", err)
	}
}

func TestDecodeSnapshotRejectsOversizedInput(t *testing.T) {
	data := make([]byte, MaxSnapshotBytes+1)
	if _, err := DecodeSnapshot(data); err == nil {
		t.Fatal("DecodeSnapshot accepted input above MaxSnapshotBytes")
	}
}

func assertNoSnapshotTemps(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if len(entry.Name()) >= len(".keystone-snapshot-") && entry.Name()[:len(".keystone-snapshot-")] == ".keystone-snapshot-" {
			t.Errorf("temporary snapshot file remains: %s", entry.Name())
		}
	}
}
