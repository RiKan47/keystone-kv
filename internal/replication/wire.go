// Package replication implements a private snapshot-plus-change TCP stream.
package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"

	"github.com/RiKan47/keystone-kv/internal/store"
)

const maxChangeBytes = 5 << 20

type frame struct {
	kind     byte
	sequence uint64
	data     []byte
}

func writeFrame(w io.Writer, f frame) error {
	var header [13]byte
	header[0] = f.kind
	binary.BigEndian.PutUint64(header[1:9], f.sequence)
	binary.BigEndian.PutUint32(header[9:13], uint32(len(f.data)))
	if _, err := io.Copy(w, bytes.NewReader(header[:])); err != nil {
		return err
	}
	_, err := io.Copy(w, bytes.NewReader(f.data))
	return err
}

func readFrame(r io.Reader) (frame, error) {
	var h [13]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return frame{}, err
	}
	f := frame{kind: h[0], sequence: binary.BigEndian.Uint64(h[1:9])}
	n := binary.BigEndian.Uint32(h[9:13])
	limit := maxChangeBytes
	switch f.kind {
	case 'S':
		limit = store.MaxSnapshotBytes
	case 'U', 'D':
	case 'H':
		if n != 0 {
			return frame{}, errors.New("invalid heartbeat")
		}
	default:
		return frame{}, errors.New("unknown replication frame")
	}
	if uint64(n) > uint64(limit) {
		return frame{}, errors.New("replication frame exceeds limit")
	}
	f.data = make([]byte, int(n))
	_, err := io.ReadFull(r, f.data)
	return f, err
}

func changeFrame(c store.Change) (frame, error) {
	f := frame{sequence: c.Sequence, kind: 'D'}
	var records []store.Record
	if c.Set != nil {
		f.kind = 'U'
		records = []store.Record{*c.Set}
	} else {
		// DEL permits duplicate keys; snapshots deliberately reject duplicates.
		seen := make(map[string]bool)
		for _, key := range c.Delete {
			if !seen[key] {
				seen[key] = true
				records = append(records, store.Record{Key: key})
			}
		}
	}
	data, err := store.EncodeSnapshot(records)
	if err != nil {
		return frame{}, err
	}
	if len(data) > maxChangeBytes {
		return frame{}, errors.New("change exceeds frame limit")
	}
	f.data = data
	return f, nil
}

func frameChange(f frame) (store.Change, error) {
	records, err := store.DecodeSnapshot(f.data)
	if err != nil {
		return store.Change{}, err
	}
	c := store.Change{Sequence: f.sequence}
	if f.kind == 'U' {
		if len(records) != 1 {
			return c, errors.New("invalid SET change")
		}
		c.Set = &records[0]
	} else if f.kind == 'D' {
		if len(records) == 0 || len(records) > 1024 {
			return c, errors.New("invalid DEL change")
		}
		c.Delete = make([]string, 0, len(records))
		for _, r := range records {
			if r.Value != "" || !r.ExpiresAt.IsZero() {
				return c, errors.New("invalid DEL record")
			}
			c.Delete = append(c.Delete, r.Key)
		}
	} else {
		return c, errors.New("unexpected change frame")
	}
	return c, nil
}
