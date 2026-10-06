package store

import (
	"bytes"
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"
)

const MaxSnapshotBytes = 64 << 20
const maxFieldBytes = 1 << 20

var snapshotMagic = []byte{'K', 'S', 'K', 'V', 0, 0, 0, 1}

// Record is an immutable copy of one key and its absolute expiration deadline.
type Record struct {
	Key       string
	Value     string
	ExpiresAt time.Time
}

func (s *Store) Records() []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.recordsLocked()
}

func (s *Store) recordsLocked() []Record {
	now := s.now()
	records := make([]Record, 0, len(s.values))
	for _, e := range s.values {
		if !e.expired(now) {
			records = append(records, Record{e.key, e.value, e.expiresAt})
		}
	}
	return records
}

// Replace validates before atomically swapping the entire keyspace. Downtime
// counts toward expiration because deadlines are absolute, not renewed TTLs.
func (s *Store) Replace(records []Record) error {
	return s.Install(records, 0)
}

// Install replaces a follower's state and sets the source stream position.
func (s *Store) Install(records []Record, sequence uint64) error {
	values := make(map[string]*entry, len(records))
	var expirations expirationHeap
	now := s.now()
	for _, r := range records {
		if len(r.Key) > maxFieldBytes || len(r.Value) > maxFieldBytes {
			return errors.New("snapshot field exceeds limit")
		}
		if _, ok := values[r.Key]; ok {
			return errors.New("duplicate snapshot key")
		}
		e := &entry{key: r.Key, value: r.Value, expiresAt: r.ExpiresAt, index: -1}
		// Keep duplicates detectable even if the first copy is expired.
		values[r.Key] = e
	}
	for key, e := range values {
		if e.expired(now) {
			delete(values, key)
			continue
		}
		if !e.expiresAt.IsZero() {
			heap.Push(&expirations, e)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values, s.expirations = values, expirations
	s.sequence = sequence
	for sub := range s.subscribers {
		s.closeLocked(sub)
	}
	return nil
}

// EncodeSnapshot uses length-prefixed binary fields and a SHA-256 checksum.
// Sorting gives stable output while keeping sorting and encoding outside locks.
func EncodeSnapshot(records []Record) ([]byte, error) {
	records = append([]Record(nil), records...)
	sort.Slice(records, func(i, j int) bool { return records[i].Key < records[j].Key })
	var b bytes.Buffer
	b.Write(snapshotMagic)
	if len(records) > MaxSnapshotBytes/9 {
		return nil, errors.New("too many snapshot entries")
	}
	_ = binary.Write(&b, binary.BigEndian, uint32(len(records)))
	for i, r := range records {
		if i > 0 && r.Key == records[i-1].Key {
			return nil, errors.New("duplicate snapshot key")
		}
		if len(r.Key) > maxFieldBytes || len(r.Value) > maxFieldBytes {
			return nil, errors.New("snapshot field exceeds limit")
		}
		deadline, err := r.ExpiresAt.MarshalBinary()
		if err != nil {
			return nil, err
		}
		if len(deadline) > 255 || b.Len()+9+len(r.Key)+len(r.Value)+len(deadline)+sha256.Size > MaxSnapshotBytes {
			return nil, errors.New("snapshot exceeds size limit")
		}
		for _, value := range []string{r.Key, r.Value} {
			_ = binary.Write(&b, binary.BigEndian, uint32(len(value)))
			b.WriteString(value)
		}
		b.WriteByte(byte(len(deadline)))
		b.Write(deadline)
	}
	sum := sha256.Sum256(b.Bytes())
	b.Write(sum[:])
	return b.Bytes(), nil
}

func DecodeSnapshot(data []byte) ([]Record, error) {
	if len(data) > MaxSnapshotBytes || len(data) < len(snapshotMagic)+4+sha256.Size {
		return nil, errors.New("invalid snapshot size")
	}
	payload := data[:len(data)-sha256.Size]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], data[len(payload):]) {
		return nil, errors.New("snapshot checksum mismatch")
	}
	r := bytes.NewReader(payload)
	magic := make([]byte, len(snapshotMagic))
	_, _ = io.ReadFull(r, magic)
	if !bytes.Equal(magic, snapshotMagic) {
		return nil, errors.New("unsupported snapshot version")
	}
	var count uint32
	if err := binary.Read(r, binary.BigEndian, &count); err != nil {
		return nil, err
	}
	// Do not allocate based on an untrusted count alone.
	if uint64(count) > uint64(r.Len()/9) {
		return nil, errors.New("invalid snapshot entry count")
	}
	// Grow only as actual records validate, rather than reserving the entire
	// claimed count before decoding the first record.
	records := make([]Record, 0, min(int(count), 1024))
	seen := make(map[string]bool)
	field := func() (string, error) {
		var size uint32
		if err := binary.Read(r, binary.BigEndian, &size); err != nil {
			return "", err
		}
		if size > maxFieldBytes || uint64(size) > uint64(r.Len()) {
			return "", errors.New("invalid snapshot field length")
		}
		data := make([]byte, int(size))
		_, err := io.ReadFull(r, data)
		return string(data), err
	}
	for range count {
		key, err := field()
		if err != nil {
			return nil, err
		}
		value, err := field()
		if err != nil {
			return nil, err
		}
		if seen[key] {
			return nil, errors.New("duplicate snapshot key")
		}
		seen[key] = true
		n, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		deadline := make([]byte, int(n))
		if _, err = io.ReadFull(r, deadline); err != nil {
			return nil, err
		}
		var expires time.Time
		if err := expires.UnmarshalBinary(deadline); err != nil {
			return nil, err
		}
		records = append(records, Record{key, value, expires})
	}
	if r.Len() != 0 {
		return nil, errors.New("snapshot has trailing data")
	}
	return records, nil
}

func (s *Store) Save(path string) error {
	// Serialize saves so an older capture cannot replace a newer one.
	s.saveMu.Lock()
	defer s.saveMu.Unlock()
	data, err := EncodeSnapshot(s.Records())
	if err != nil {
		return err
	}
	directory := filepath.Dir(path)
	if err = os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(directory, ".keystone-snapshot-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	dir, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err = dir.Sync(); err != nil {
		return fmt.Errorf("sync snapshot directory: %w", err)
	}
	return nil
}

func (s *Store) Load(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxSnapshotBytes+1))
	if err != nil {
		return err
	}
	records, err := DecodeSnapshot(data)
	if err != nil {
		return err
	}
	return s.Replace(records)
}
