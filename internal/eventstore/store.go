// Package eventstore keeps append-only event streams with optimistic locking.
//
// A stream is the full history of one aggregate (here: one task). Every event
// in a stream has a version: 1, 2, 3, ... with no gaps. A writer says which
// version it last saw ("expected version"); if someone else appended in the
// meantime, the append fails with ErrConflict and nothing is written. This is
// optimistic locking: no lock is held while the writer thinks, the store only
// checks at write time.
//
// The package knows nothing about tasks: events are a type name plus a JSON
// body. This package is the port: the interface and its types. Adapters live
// in sub-packages (memory, file, dynamodb) and all pass one
// contract suite, eventstoretest.Run.
package eventstore

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// ErrConflict means the stream's current version is not the expected one.
var ErrConflict = errors.New("eventstore: version conflict")

// ErrTooLarge means an event is bigger than the store can keep in one
// record (DynamoDB: 400 KB per item). Nothing is written.
var ErrTooLarge = errors.New("eventstore: event too large")

// ErrClosed is returned after Close.
var ErrClosed = errors.New("eventstore: closed")

// Event is what a writer hands to Append.
type Event struct {
	Type string
	Data json.RawMessage
}

// Record is a stored event: the Event plus where and when it was stored.
type Record struct {
	Stream     string          `json:"stream"`
	Version    int64           `json:"version"`
	Type       string          `json:"type"`
	Data       json.RawMessage `json:"data"`
	RecordedAt time.Time       `json:"recorded_at"`
}

// Store is the contract every event store implements.
//
// Implementations must be safe for concurrent use by many goroutines.
type Store interface {
	// Append adds events to the end of a stream as one unit.
	// expectedVersion is the version of the last event the caller has seen;
	// 0 means "the stream must not exist yet". On success it returns the
	// stream's new version. On a mismatch it returns an error wrapping
	// ErrConflict and stores nothing.
	Append(ctx context.Context, stream string, expectedVersion int64, events ...Event) (int64, error)

	// Load returns every record of a stream, oldest first.
	// A stream that does not exist gives an empty slice and no error.
	Load(ctx context.Context, stream string) ([]Record, error)

	// Streams returns the names of every stream, sorted. The relay uses it
	// once at start-up to find tasks left open. It reads the whole store;
	// fine for a file, a Scan on DynamoDB (an index of open tasks would
	// replace it when that gets slow).
	Streams(ctx context.Context) ([]string, error)

	// Close releases resources. Append and Load return ErrClosed after it;
	// closing twice is allowed and returns nil.
	Close() error
}
