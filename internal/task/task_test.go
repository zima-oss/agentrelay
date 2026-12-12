package task

import (
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)

func created(n int) TaskCreated {
	calls := make([]Call, n)
	for i := range calls {
		calls[i] = Call{Tool: "sha256", Args: json.RawMessage(`{"text":"x"}`)}
	}
	return TaskCreated{TaskID: "task_1", RequestHash: RequestHash(calls), Calls: calls, At: t0}
}

func TestNewTask(t *testing.T) {
	tooMany := make([]Call, MaxCalls+1)
	for i := range tooMany {
		tooMany[i] = Call{Tool: "sha256"}
	}
	tests := []struct {
		name    string
		id, key string
		calls   []Call
		wantErr string // "" means success
	}{
		{"ok", "task_1", "k", []Call{{Tool: "sha256", Args: json.RawMessage(`{"text":"a"}`)}}, ""},
		{"nil args become {}", "task_1", "", []Call{{Tool: "sha256"}}, ""},
		{"empty id", "", "", []Call{{Tool: "sha256"}}, "empty task id"},
		{"no calls", "task_1", "", nil, "need 1.."},
		{"too many calls", "task_1", "", tooMany, "need 1.."},
		{"blank tool", "task_1", "", []Call{{Tool: "  "}}, "empty tool name"},
		{"args not an object", "task_1", "", []Call{{Tool: "a", Args: json.RawMessage(`[1]`)}}, "JSON object"},
		{"args broken json", "task_1", "", []Call{{Tool: "a", Args: json.RawMessage(`{"a":`)}}, "args"},
		{"key too long", "task_1", strings.Repeat("k", MaxIdempotencyKey+1), []Call{{Tool: "a"}}, "longer than"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev, err := NewTask(tt.id, tt.key, tt.calls, t0)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("NewTask() error = %v", err)
				}
				if ev.TaskID != tt.id || ev.RequestHash == "" {
					t.Errorf("NewTask() = %+v", ev)
				}
				return
			}
			if !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("NewTask() error = %v, want ErrInvalidRequest containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestRequestHashIgnoresJSONFormatting(t *testing.T) {
	a, err := NewTask("t", "", []Call{{Tool: "x", Args: json.RawMessage(`{"a": 1, "b": [1, 2]}`)}}, t0)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewTask("t", "", []Call{{Tool: " x ", Args: json.RawMessage("{\n\"b\":[1,2],\"a\":1}")}}, t0)
	if err != nil {
		t.Fatal(err)
	}
	if a.RequestHash != b.RequestHash {
		t.Errorf("hashes differ for equal requests: %s vs %s", a.RequestHash, b.RequestHash)
	}
	c, _ := NewTask("t", "", []Call{{Tool: "x", Args: json.RawMessage(`{"a":2,"b":[1,2]}`)}}, t0)
	if a.RequestHash == c.RequestHash {
		t.Error("different requests produced the same hash")
	}
}

func TestArgsKeepBigNumbersExact(t *testing.T) {
	ev, err := NewTask("t", "", []Call{{Tool: "x", Args: json.RawMessage(`{"id": 9007199254740993}`)}}, t0)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(ev.Calls[0].Args); got != `{"id":9007199254740993}` {
		t.Errorf("args = %s", got)
	}
	if _, err := NewTask("t", "", []Call{{Tool: "x", Args: json.RawMessage(`{"a":1} {"b":2}`)}}, t0); err == nil {
		t.Error("trailing data accepted")
	}
}

func TestIDForKeyIsStable(t *testing.T) {
	first, second := IDForKey("abc"), IDForKey("abc") // computed separately: the same input must give the same id
	if first != second {
		t.Error("same key, different ids")
	}
	if IDForKey("abc") == IDForKey("abd") {
		t.Error("different keys, same id")
	}
	firstRandom, secondRandom := NewID(), NewID()
	if firstRandom == secondRandom {
		t.Error("two random ids are equal")
	}
}

func TestReplayHappyPath(t *testing.T) {
	events := []Event{
		created(2),
		ToolCallStarted{Index: 0, At: t0},
		ToolCallStarted{Index: 1, At: t0},
		ToolCallFinished{Index: 1, Error: "boom", DurationMS: 3, At: t0},
		ToolCallFinished{Index: 0, Output: json.RawMessage(`{"ok":true}`), DurationMS: 5, At: t0.Add(time.Second)},
	}
	got, err := Replay(events)
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got.Version != 5 || got.Status != StatusRunning {
		t.Fatalf("version/status = %d/%s, want 5/running", got.Version, got.Status)
	}
	if got.Calls[0].Status != CallSucceeded || string(got.Calls[0].Output) != `{"ok":true}` {
		t.Errorf("call 0 = %+v", got.Calls[0])
	}
	if got.Calls[1].Status != CallFailed || got.Calls[1].Error != "boom" {
		t.Errorf("call 1 = %+v", got.Calls[1])
	}
	if !got.AllCallsFinished() {
		t.Error("AllCallsFinished() = false")
	}
	out, ok := got.Outcome(t0).(TaskFailed)
	if !ok || out.Reason != "1 of 2 tool calls failed" {
		t.Fatalf("Outcome() = %#v", got.Outcome(t0))
	}
	if err := got.Apply(out); err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusFailed || got.Version != 6 {
		t.Errorf("after TaskFailed: %s v%d", got.Status, got.Version)
	}
}

func TestRetriedCallCountsAttempts(t *testing.T) {
	got, err := Replay([]Event{
		created(1),
		ToolCallStarted{Index: 0, At: t0}, // runner 1 crashed here
		ToolCallStarted{Index: 0, At: t0}, // runner 2 retries
		ToolCallFinished{Index: 0, Output: json.RawMessage(`{}`), At: t0},
		TaskCompleted{At: t0},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Calls[0].Attempts != 2 || got.Status != StatusCompleted {
		t.Errorf("attempts/status = %d/%s", got.Calls[0].Attempts, got.Status)
	}
}

func TestReplayRejectsBrokenHistory(t *testing.T) {
	tests := []struct {
		name   string
		events []Event
	}{
		{"first event not TaskCreated", []Event{ToolCallStarted{}}},
		{"two TaskCreated", []Event{created(1), created(1)}},
		{"index out of range", []Event{created(1), ToolCallStarted{Index: 1}}},
		{"negative index", []Event{created(1), ToolCallStarted{Index: -1}}},
		{"finish before start", []Event{created(1), ToolCallFinished{Index: 0}}},
		{"start after finish", []Event{created(1), ToolCallStarted{}, ToolCallFinished{}, ToolCallStarted{}}},
		{"completed with open calls", []Event{created(1), TaskCompleted{}}},
		{"event after terminal", []Event{created(1), TaskFailed{}, ToolCallStarted{}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Replay(tt.events)
			if !errors.Is(err, ErrInvalidEvent) {
				t.Fatalf("Replay() error = %v, want ErrInvalidEvent", err)
			}
		})
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	events := []Event{
		created(2),
		ToolCallStarted{Index: 1, At: t0},
		ToolCallFinished{Index: 1, Output: json.RawMessage(`{"a":1}`), DurationMS: 7, At: t0},
		TaskCompleted{At: t0},
		TaskFailed{Reason: "r", At: t0},
	}
	for _, e := range events {
		typ, data, err := Encode(e)
		if err != nil {
			t.Fatal(err)
		}
		back, err := Decode(typ, data)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(e, back) {
			t.Errorf("round trip changed %s:\n got %#v\nwant %#v", typ, back, e)
		}
	}
	if _, err := Decode("TaskExploded", []byte(`{}`)); !errors.Is(err, ErrUnknownEventType) {
		t.Errorf("Decode(unknown) error = %v", err)
	}
}

func TestCloneIsIndependent(t *testing.T) {
	orig, _ := Replay([]Event{created(1)})
	c := orig.Clone()
	c.Calls[0].Status = CallFailed
	if orig.Calls[0].Status != CallPending {
		t.Error("editing the clone changed the original")
	}
}

// FuzzDecode feeds random bytes to the event decoder. It must never panic,
// and anything it accepts must survive an Encode/Decode round trip.
// Run longer with: go test ./internal/task -run=^$ -fuzz=FuzzDecode -fuzztime=30s
func FuzzDecode(f *testing.F) {
	f.Add(TypeTaskCreated, []byte(`{"task_id":"t","calls":[{"tool":"x","args":{}}]}`))
	f.Add(TypeToolCallFinished, []byte(`{"index":3,"output":{"a":[1,2]},"duration_ms":-1}`))
	f.Add(TypeTaskFailed, []byte(`{"reason":"\u0000"}`))
	f.Add("nope", []byte(`null`))
	f.Fuzz(func(t *testing.T, typ string, data []byte) {
		ev, err := Decode(typ, data)
		if err != nil {
			return
		}
		typ2, data2, err := Encode(ev)
		if err != nil {
			// json.RawMessage fields hold what the decoder accepted,
			// so re-encoding must work.
			t.Fatalf("Encode after Decode failed: %v", err)
		}
		ev2, err := Decode(typ2, data2)
		if err != nil {
			t.Fatalf("second Decode failed: %v", err)
		}
		// Compare the JSON forms: RawMessage may be re-compacted.
		_, data3, _ := Encode(ev2)
		if string(data2) != string(data3) {
			t.Fatalf("not stable:\n%s\n%s", data2, data3)
		}
		// Applying arbitrary events must return errors, never panic.
		var tk Task
		_ = tk.Apply(ev)
	})
}

// BenchmarkReplay measures the hot path of every read: folding the history.
// Profile it with:
//
//	go test ./internal/task -run=^$ -bench=Replay -benchmem -cpuprofile=cpu.prof
//	go tool pprof -http=:0 cpu.prof
func BenchmarkReplay(b *testing.B) {
	for _, n := range []int{4, 32} {
		events := []Event{created(n)}
		for i := range n {
			events = append(events,
				ToolCallStarted{Index: i, At: t0},
				ToolCallFinished{Index: i, Output: json.RawMessage(`{"sha256":"abc"}`), At: t0})
		}
		events = append(events, TaskCompleted{At: t0})
		b.Run("calls="+strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Replay(events); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
