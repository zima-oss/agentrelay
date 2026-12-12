package eventstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Memory is an in-process Store. It is the reference implementation for
// tests, and File reuses it as an index of what is on disk.
type Memory struct {
	// mu guards everything below. RWMutex lets many Load calls read at once
	// while Append takes the exclusive lock.
	mu      sync.RWMutex
	streams map[string][]Record
	closed  bool
	now     func() time.Time
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory {
	return &Memory{streams: make(map[string][]Record), now: time.Now}
}

// Append implements Store.
func (m *Memory) Append(ctx context.Context, stream string, expected int64, events ...Event) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	recs, err := m.prepareLocked(ctx, stream, expected, events)
	if err != nil {
		return 0, err
	}
	m.commitLocked(stream, recs)
	return recs[len(recs)-1].Version, nil
}

// prepareLocked checks the expected version and builds the records, without
// changing anything. The "Locked" suffix is a Go convention: the caller must
// already hold m.mu.
func (m *Memory) prepareLocked(ctx context.Context, stream string, expected int64, events []Event) ([]Record, error) {
	if m.closed {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stream == "" {
		return nil, errors.New("eventstore: empty stream name")
	}
	if len(events) == 0 {
		return nil, errors.New("eventstore: append of zero events")
	}
	current := int64(len(m.streams[stream]))
	if current != expected {
		return nil, fmt.Errorf("%w: stream %s is at version %d, expected %d", ErrConflict, stream, current, expected)
	}
	now := m.now().UTC()
	recs := make([]Record, len(events))
	for index, event := range events {
		if event.Type == "" {
			return nil, fmt.Errorf("eventstore: event %d has no type", index)
		}
		recs[index] = Record{Stream: stream, Version: expected + int64(index) + 1, Type: event.Type, Data: event.Data, RecordedAt: now}
	}
	return recs, nil
}

func (m *Memory) commitLocked(stream string, recs []Record) {
	m.streams[stream] = append(m.streams[stream], recs...)
}

// Load implements Store.
func (m *Memory) Load(ctx context.Context, stream string) ([]Record, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Copy: the caller must not see (or race with) later appends that
	// reuse the same backing array.
	return append([]Record(nil), m.streams[stream]...), nil
}

// Close implements Store.
func (m *Memory) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}
