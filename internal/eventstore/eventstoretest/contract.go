// Package eventstoretest is the contract every event store adapter passes.
// Each adapter's tests call Run with a function that opens a fresh store.
package eventstoretest

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/zima-oss/agentrelay/internal/eventstore"
)

func ev(typ string) eventstore.Event {
	return eventstore.Event{Type: typ, Data: json.RawMessage(`{"n":1}`)}
}

// Run checks the eventstore.Store contract. open must return a new, empty
// store each time it is called.
func Run(t *testing.T, open func(t *testing.T) eventstore.Store) {
	t.Helper()
	ctx := context.Background()
	t.Run("append and load in order", func(t *testing.T) {
		s := open(t)
		defer s.Close()
		v, err := s.Append(ctx, "a", 0, ev("X"), ev("Y"))
		if err != nil || v != 2 {
			t.Fatalf("Append = %d, %v; want 2, nil", v, err)
		}
		if v, err = s.Append(ctx, "a", 2, ev("Z")); err != nil || v != 3 {
			t.Fatalf("Append = %d, %v; want 3, nil", v, err)
		}
		recs, err := s.Load(ctx, "a")
		if err != nil {
			t.Fatal(err)
		}
		var types string
		for i, r := range recs {
			if r.Version != int64(i+1) || r.Stream != "a" || r.RecordedAt.IsZero() {
				t.Errorf("record %d = %+v", i, r)
			}
			types += r.Type
		}
		if types != "XYZ" {
			t.Errorf("types = %q, want XYZ", types)
		}
	})
	t.Run("missing stream is empty", func(t *testing.T) {
		s := open(t)
		defer s.Close()
		recs, err := s.Load(ctx, "nope")
		if err != nil || len(recs) != 0 {
			t.Fatalf("Load = %v, %v", recs, err)
		}
	})
	t.Run("wrong expected version is a conflict", func(t *testing.T) {
		s := open(t)
		defer s.Close()
		if _, err := s.Append(ctx, "a", 0, ev("X")); err != nil {
			t.Fatal(err)
		}
		for _, expected := range []int64{0, 2, 5} {
			if _, err := s.Append(ctx, "a", expected, ev("Y")); !errors.Is(err, eventstore.ErrConflict) {
				t.Errorf("Append(expected=%d) error = %v, want eventstore.ErrConflict", expected, err)
			}
		}
		recs, _ := s.Load(ctx, "a")
		if len(recs) != 1 {
			t.Errorf("conflicting appends wrote something: %d records", len(recs))
		}
	})
	t.Run("bad input", func(t *testing.T) {
		s := open(t)
		defer s.Close()
		if _, err := s.Append(ctx, "", 0, ev("X")); err == nil {
			t.Error("empty stream accepted")
		}
		if _, err := s.Append(ctx, "a", 0); err == nil {
			t.Error("zero events accepted")
		}
		if _, err := s.Append(ctx, "a", 0, eventstore.Event{}); err == nil {
			t.Error("event without type accepted")
		}
	})
	t.Run("cancelled context", func(t *testing.T) {
		s := open(t)
		defer s.Close()
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := s.Append(cctx, "a", 0, ev("X")); !errors.Is(err, context.Canceled) {
			t.Errorf("Append error = %v, want context.Canceled", err)
		}
	})
	t.Run("streams are listed sorted", func(t *testing.T) {
		s := open(t)
		defer s.Close()
		if names, err := s.Streams(ctx); err != nil || len(names) != 0 {
			t.Fatalf("empty store Streams = %v, %v", names, err)
		}
		for _, name := range []string{"b", "a", "c"} {
			if _, err := s.Append(ctx, name, 0, ev("X")); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.Append(ctx, "a", 1, ev("Y")); err != nil {
			t.Fatal(err)
		}
		names, err := s.Streams(ctx)
		if err != nil || len(names) != 3 || names[0] != "a" || names[1] != "b" || names[2] != "c" {
			t.Errorf("Streams = %v, %v; want [a b c]", names, err)
		}
	})
	t.Run("closed", func(t *testing.T) {
		s := open(t)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Append(ctx, "a", 0, ev("X")); !errors.Is(err, eventstore.ErrClosed) {
			t.Errorf("Append after Close error = %v", err)
		}
		if _, err := s.Load(ctx, "a"); !errors.Is(err, eventstore.ErrClosed) {
			t.Errorf("Load after Close error = %v", err)
		}
		if _, err := s.Streams(ctx); !errors.Is(err, eventstore.ErrClosed) {
			t.Errorf("Streams after Close error = %v", err)
		}
	})
	t.Run("concurrent writers to one stream", func(t *testing.T) {
		// 50 goroutines race to append version 1. Exactly one must win.
		// Run with -race: this is the test that proves the locking.
		s := open(t)
		defer s.Close()
		const n = 50
		var wg sync.WaitGroup
		var mu sync.Mutex
		wins, conflicts := 0, 0
		for range n {
			wg.Go(func() {
				_, err := s.Append(ctx, "race", 0, ev("X"))
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					wins++
				case errors.Is(err, eventstore.ErrConflict):
					conflicts++
				default:
					t.Errorf("unexpected error: %v", err)
				}
			})
		}
		wg.Wait()
		if wins != 1 || conflicts != n-1 {
			t.Errorf("wins=%d conflicts=%d, want 1 and %d", wins, conflicts, n-1)
		}
	})
	t.Run("concurrent writers with retry", func(t *testing.T) {
		// The usual client pattern: on conflict, reload and try again.
		s := open(t)
		defer s.Close()
		const n = 20
		var wg sync.WaitGroup
		for range n {
			wg.Go(func() {
				for {
					recs, err := s.Load(ctx, "counter")
					if err != nil {
						t.Error(err)
						return
					}
					_, err = s.Append(ctx, "counter", int64(len(recs)), ev("Inc"))
					if err == nil {
						return
					}
					if !errors.Is(err, eventstore.ErrConflict) {
						t.Error(err)
						return
					}
				}
			})
		}
		wg.Wait()
		recs, _ := s.Load(ctx, "counter")
		if len(recs) != n {
			t.Errorf("got %d records, want %d", len(recs), n)
		}
	})
}
