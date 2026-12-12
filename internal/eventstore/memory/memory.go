// Package memory is the in-process event store: the reference adapter for
// tests, and its Index is the in-memory core the file adapter reuses.
package memory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/zima-oss/agentrelay/internal/eventstore"
)

// Index holds streams in a map. It has no lock: the store that owns it
// guards it with its own mutex, so the file adapter can make "write to disk,
// then update the index" one step under one lock.
type Index struct {
	streams map[string][]eventstore.Record
}

// NewIndex returns an empty index.
func NewIndex() *Index {
	return &Index{streams: make(map[string][]eventstore.Record)}
}

// Prepare checks the expected version and builds the records, without
// changing anything.
func (x *Index) Prepare(stream string, expected int64, events []eventstore.Event, now time.Time) ([]eventstore.Record, error) {
	if stream == "" {
		return nil, errors.New("eventstore: empty stream name")
	}
	if len(events) == 0 {
		return nil, errors.New("eventstore: append of zero events")
	}
	current := x.Version(stream)
	if current != expected {
		return nil, fmt.Errorf("%w: stream %s is at version %d, expected %d", eventstore.ErrConflict, stream, current, expected)
	}
	recs := make([]eventstore.Record, len(events))
	for index, event := range events {
		if event.Type == "" {
			return nil, fmt.Errorf("eventstore: event %d has no type", index)
		}
		recs[index] = eventstore.Record{Stream: stream, Version: expected + int64(index) + 1,
			Type: event.Type, Data: event.Data, RecordedAt: now.UTC()}
	}
	return recs, nil
}

// Commit adds prepared records to their stream.
func (x *Index) Commit(stream string, recs []eventstore.Record) {
	x.streams[stream] = append(x.streams[stream], recs...)
}

// Version is the stream's last version, 0 for a stream that does not exist.
func (x *Index) Version(stream string) int64 { return int64(len(x.streams[stream])) }

// Load returns a copy of a stream's records. A copy, so the caller does not
// see (or race with) later appends that reuse the same backing array.
func (x *Index) Load(stream string) []eventstore.Record {
	return append([]eventstore.Record(nil), x.streams[stream]...)
}

// Streams returns the stream names, sorted (map order is random in Go).
func (x *Index) Streams() []string {
	names := make([]string, 0, len(x.streams))
	for name := range x.streams {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// Store is an in-process eventstore.Store. Safe for concurrent use.
type Store struct {
	// mu guards everything below. RWMutex lets many Load calls read at once
	// while Append takes the exclusive lock.
	mu     sync.RWMutex
	idx    *Index
	closed bool
	now    func() time.Time
}

// New returns an empty in-memory store.
func New() *Store {
	return &Store{idx: NewIndex(), now: time.Now}
}

// Append implements eventstore.Store.
func (s *Store) Append(ctx context.Context, stream string, expected int64, events ...eventstore.Event) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usableLocked(ctx); err != nil {
		return 0, err
	}
	recs, err := s.idx.Prepare(stream, expected, events, s.now())
	if err != nil {
		return 0, err
	}
	s.idx.Commit(stream, recs)
	return recs[len(recs)-1].Version, nil
}

// Load implements eventstore.Store.
func (s *Store) Load(ctx context.Context, stream string) ([]eventstore.Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.usableLocked(ctx); err != nil {
		return nil, err
	}
	return s.idx.Load(stream), nil
}

// Streams implements eventstore.Store.
func (s *Store) Streams(ctx context.Context) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.usableLocked(ctx); err != nil {
		return nil, err
	}
	return s.idx.Streams(), nil
}

// usableLocked is the common "closed or cancelled?" check. The "Locked"
// suffix is a Go convention: the caller must already hold s.mu.
func (s *Store) usableLocked(ctx context.Context) error {
	if s.closed {
		return eventstore.ErrClosed
	}
	return ctx.Err()
}

// Close implements eventstore.Store.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}
