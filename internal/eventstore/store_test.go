package eventstore

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// The same contract runs against every implementation. When the DynamoDB
// store arrives, it gets one more entry in this map and nothing else changes.
func stores(t *testing.T) map[string]func(t *testing.T) Store {
	return map[string]func(t *testing.T) Store{
		"memory": func(t *testing.T) Store { return NewMemory() },
		"file": func(t *testing.T) Store {
			s, err := OpenFile(filepath.Join(t.TempDir(), "events.jsonl"), FileOptions{NoSync: true})
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
	}
}

func ev(typ string) Event { return Event{Type: typ, Data: json.RawMessage(`{"n":1}`)} }

func TestStoreContract(t *testing.T) {
	ctx := context.Background()
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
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
					if _, err := s.Append(ctx, "a", expected, ev("Y")); !errors.Is(err, ErrConflict) {
						t.Errorf("Append(expected=%d) error = %v, want ErrConflict", expected, err)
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
				if _, err := s.Append(ctx, "a", 0, Event{}); err == nil {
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
			t.Run("closed", func(t *testing.T) {
				s := open(t)
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Append(ctx, "a", 0, ev("X")); !errors.Is(err, ErrClosed) {
					t.Errorf("Append after Close error = %v", err)
				}
				if _, err := s.Load(ctx, "a"); !errors.Is(err, ErrClosed) {
					t.Errorf("Load after Close error = %v", err)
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
						case errors.Is(err, ErrConflict):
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
							if !errors.Is(err, ErrConflict) {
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
		})
	}
}

func TestFileSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sub", "events.jsonl")
	s, err := OpenFile(path, FileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, "a", 0, ev("X"), ev("Y")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, "b", 0, ev("Z")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := OpenFile(path, FileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	a, _ := s2.Load(ctx, "a")
	b, _ := s2.Load(ctx, "b")
	if len(a) != 2 || len(b) != 1 || a[1].Type != "Y" {
		t.Fatalf("after reopen a=%v b=%v", a, b)
	}
	// Versions continue where they stopped.
	if v, err := s2.Append(ctx, "a", 2, ev("W")); err != nil || v != 3 {
		t.Fatalf("Append after reopen = %d, %v", v, err)
	}
}

func TestFileRepairsTornTail(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "events.jsonl")
	s, err := OpenFile(path, FileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, "a", 0, ev("X")); err != nil {
		t.Fatal(err)
	}
	s.Close()

	// Simulate a crash in the middle of writing the second line.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString(`{"stream":"a","version":2,"ty`)
	f.Close()

	s2, err := OpenFile(path, FileOptions{})
	if err != nil {
		t.Fatalf("OpenFile after torn write: %v", err)
	}
	defer s2.Close()
	recs, _ := s2.Load(ctx, "a")
	if len(recs) != 1 {
		t.Fatalf("got %d records, want 1", len(recs))
	}
	// The next append must land on a clean line.
	if _, err := s2.Append(ctx, "a", 1, ev("Y")); err != nil {
		t.Fatal(err)
	}
	s2.Close()
	s3, err := OpenFile(path, FileOptions{})
	if err != nil {
		t.Fatalf("reopen after repair: %v", err)
	}
	defer s3.Close()
	if recs, _ := s3.Load(ctx, "a"); len(recs) != 2 {
		t.Errorf("got %d records after repair, want 2", len(recs))
	}
}

func TestFileRefusesSecondProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	s, err := OpenFile(path, FileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// A second open of the same file (in a real deployment: a second
	// process) must fail instead of interleaving writes.
	if s2, err := OpenFile(path, FileOptions{}); err == nil {
		s2.Close()
		t.Fatal("second OpenFile succeeded")
	}
	s.Close()
	s3, err := OpenFile(path, FileOptions{})
	if err != nil {
		t.Fatalf("reopen after Close: %v", err)
	}
	s3.Close()
}

func TestFileRejectsCorruptMiddle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	content := `{"stream":"a","version":1,"type":"X","data":{}}` + "\n" +
		"garbage\n" +
		`{"stream":"a","version":2,"type":"Y","data":{}}` + "\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFile(path, FileOptions{}); err == nil {
		t.Fatal("OpenFile accepted a corrupt line in the middle")
	}
}

func TestFileRejectsVersionGap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	content := `{"stream":"a","version":1,"type":"X","data":{}}` + "\n" +
		`{"stream":"a","version":3,"type":"Y","data":{}}` + "\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFile(path, FileOptions{}); err == nil {
		t.Fatal("OpenFile accepted a version gap")
	}
}
