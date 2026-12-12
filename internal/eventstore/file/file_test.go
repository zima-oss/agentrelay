package file

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/eventstore/eventstoretest"
)

func TestContract(t *testing.T) {
	eventstoretest.Run(t, func(t *testing.T) eventstore.Store {
		s, err := Open(filepath.Join(t.TempDir(), "events.jsonl"), Options{NoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		return s
	})
}

func ev(typ string) eventstore.Event {
	return eventstore.Event{Type: typ, Data: json.RawMessage(`{"n":1}`)}
}

func TestFileSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sub", "events.jsonl")
	s, err := Open(path, Options{})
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

	s2, err := Open(path, Options{})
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
	s, err := Open(path, Options{})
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

	s2, err := Open(path, Options{})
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
	s3, err := Open(path, Options{})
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
	s, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	// A second open of the same file (in a real deployment: a second
	// process) must fail instead of interleaving writes.
	if s2, err := Open(path, Options{}); err == nil {
		s2.Close()
		t.Fatal("second OpenFile succeeded")
	}
	s.Close()
	s3, err := Open(path, Options{})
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
	if _, err := Open(path, Options{}); err == nil {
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
	if _, err := Open(path, Options{}); err == nil {
		t.Fatal("OpenFile accepted a version gap")
	}
}
