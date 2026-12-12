package tools

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func builtins(t *testing.T) *Registry {
	t.Helper()
	r, err := NewRegistry(Builtins()...)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestBuiltins(t *testing.T) {
	r := builtins(t)
	tests := []struct {
		tool, args string
		want       string // exact JSON output; "" when an error is expected
		wantErr    string
	}{
		{"sha256", `{"text":"abc"}`, `{"sha256":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}`, ""},
		{"sha256", `{}`, `{"sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}`, ""},
		{"sha256", `{"txt":"abc"}`, "", "unknown field"},
		{"text_stats", `{"text":"héllo wörld\nok\n"}`, `{"chars":15,"bytes":17,"words":3,"lines":2}`, ""},
		{"text_stats", `{"text":""}`, `{"chars":0,"bytes":0,"words":0,"lines":0}`, ""},
		{"sleep", `{"ms":1}`, `{"slept_ms":1}`, ""},
		{"sleep", `{"ms":-5}`, "", "0..10000"},
		{"fail", `{"message":"nope"}`, "", "nope"},
		{"fail", `{}`, "", "on purpose"},
		{"missing", `{}`, "", "unknown tool"},
	}
	for _, tt := range tests {
		t.Run(tt.tool+" "+tt.args, func(t *testing.T) {
			out, err := r.Call(context.Background(), tt.tool, json.RawMessage(tt.args))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if string(out) != tt.want {
				t.Errorf("output = %s, want %s", out, tt.want)
			}
		})
	}
}

func TestSleepStopsOnCancel(t *testing.T) {
	r := builtins(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := r.Call(ctx, "sleep", json.RawMessage(`{"ms":5000}`))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want DeadlineExceeded", err)
	}
	if time.Since(start) > time.Second {
		t.Error("sleep ignored the context")
	}
}

func TestPanickingToolBecomesError(t *testing.T) {
	r, err := NewRegistry(Tool{Name: "boom", Run: func(context.Context, json.RawMessage) (json.RawMessage, error) {
		panic("kaboom")
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Call(context.Background(), "boom", nil); err == nil || !strings.Contains(err.Error(), "kaboom") {
		t.Fatalf("error = %v", err)
	}
}

func TestNewRegistryRejectsBadTools(t *testing.T) {
	run := func(context.Context, json.RawMessage) (json.RawMessage, error) { return nil, nil }
	if _, err := NewRegistry(Tool{Name: "a", Run: run}, Tool{Name: "a", Run: run}); err == nil {
		t.Error("duplicate accepted")
	}
	if _, err := NewRegistry(Tool{Name: "", Run: run}); err == nil {
		t.Error("empty name accepted")
	}
	if _, err := NewRegistry(Tool{Name: "a"}); err == nil {
		t.Error("nil Run accepted")
	}
}

func TestListIsSorted(t *testing.T) {
	var names []string
	for _, tl := range builtins(t).List() {
		names = append(names, tl.Name)
	}
	if got := strings.Join(names, ","); got != "fail,sha256,sleep,text_stats" {
		t.Errorf("List() = %s", got)
	}
}
