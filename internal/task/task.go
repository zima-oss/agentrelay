package task

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Limits on what one task may ask for.
const (
	MaxCalls          = 32
	MaxIdempotencyKey = 255
)

// ErrInvalidRequest marks a request the client must fix (HTTP 400).
var ErrInvalidRequest = errors.New("invalid request")

// ErrInvalidEvent marks an event that does not fit the current state.
// Seeing it while replaying means the stored history is broken.
var ErrInvalidEvent = errors.New("invalid event for task state")

// Status of a whole task.
type Status string

// The possible values of Status.
const (
	StatusPending   Status = "pending"   // created, no call started yet
	StatusRunning   Status = "running"   // at least one call started
	StatusCompleted Status = "completed" // all calls succeeded
	StatusFailed    Status = "failed"    // ended, at least one call failed
)

// Terminal reports whether no more events may follow.
func (s Status) Terminal() bool { return s == StatusCompleted || s == StatusFailed }

// CallStatus of one tool call.
type CallStatus string

// The possible values of CallStatus.
const (
	CallPending   CallStatus = "pending"
	CallRunning   CallStatus = "running"
	CallSucceeded CallStatus = "succeeded"
	CallFailed    CallStatus = "failed"
)

// CallState is the projected state of one call.
type CallState struct {
	Call
	Status     CallStatus      `json:"status"`
	Attempts   int             `json:"attempts"`
	Output     json.RawMessage `json:"output,omitempty"`
	Error      string          `json:"error,omitempty"`
	DurationMS int64           `json:"duration_ms,omitempty"`
}

// Task is the read model: the state you get by applying every event in order.
type Task struct {
	ID             string      `json:"id"`
	IdempotencyKey string      `json:"idempotency_key,omitempty"`
	RequestHash    string      `json:"request_hash"`
	Status         Status      `json:"status"`
	Calls          []CallState `json:"calls"`
	FailReason     string      `json:"fail_reason,omitempty"`
	TraceParent    string      `json:"traceparent,omitempty"`
	CreatedAt      time.Time   `json:"created_at"`
	UpdatedAt      time.Time   `json:"updated_at"`
	// Version is the number of events applied. The next event gets Version+1.
	// Writers pass it to the store as the expected version (optimistic locking).
	Version int64 `json:"version"`
}

// NewTask validates a request and returns the event that creates the task.
// It does not check tool names: the tool registry lives outside the domain.
func NewTask(id, idempotencyKey string, calls []Call, now time.Time) (TaskCreated, error) {
	if id == "" {
		return TaskCreated{}, fmt.Errorf("%w: empty task id", ErrInvalidRequest)
	}
	if len(idempotencyKey) > MaxIdempotencyKey {
		return TaskCreated{}, fmt.Errorf("%w: idempotency key longer than %d bytes", ErrInvalidRequest, MaxIdempotencyKey)
	}
	if len(calls) == 0 || len(calls) > MaxCalls {
		return TaskCreated{}, fmt.Errorf("%w: need 1..%d calls, got %d", ErrInvalidRequest, MaxCalls, len(calls))
	}
	norm := make([]Call, len(calls))
	for index, call := range calls {
		name := strings.TrimSpace(call.Tool)
		if name == "" {
			return TaskCreated{}, fmt.Errorf("%w: call %d: empty tool name", ErrInvalidRequest, index)
		}
		args, err := normalizeArgs(call.Args)
		if err != nil {
			return TaskCreated{}, fmt.Errorf("%w: call %d: %w", ErrInvalidRequest, index, err)
		}
		norm[index] = Call{Tool: name, Args: args}
	}
	return TaskCreated{
		TaskID:         id,
		IdempotencyKey: idempotencyKey,
		RequestHash:    RequestHash(norm),
		Calls:          norm,
		At:             now.UTC(),
	}, nil
}

// normalizeArgs requires a JSON object (or nothing) and rewrites it in a
// canonical form, so equal requests hash the same however they were
// written: `{"b": 1, "a": 2}` and `{"a":2,"b":1}` both become `{"a":2,"b":1}`.
//
// Trick: decode into `any` and encode again. encoding/json writes map keys
// sorted, and drops whitespace. UseNumber keeps numbers as their original
// text (json.Number) instead of float64, so 9007199254740993 stays exact.
func normalizeArgs(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`), nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return nil, fmt.Errorf("args: %w", err)
	}
	if dec.More() {
		return nil, errors.New("args: trailing data after the JSON object")
	}
	if _, ok := decoded.(map[string]any); !ok {
		return nil, errors.New("args must be a JSON object")
	}
	out, err := json.Marshal(decoded)
	if err != nil {
		return nil, fmt.Errorf("args: %w", err)
	}
	return out, nil
}

// RequestHash fingerprints normalized calls. Two requests with the same
// idempotency key must have the same hash, or the second one is rejected.
func RequestHash(calls []Call) string {
	// json.Marshal of a []Call is deterministic: struct fields keep their
	// order and Args is already canonical (see normalizeArgs).
	encoded, err := json.Marshal(calls)
	if err != nil {
		panic(fmt.Sprintf("task: marshal calls: %v", err)) // cannot happen for valid RawMessage
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// IDForKey derives a task id from an idempotency key. The same key always
// maps to the same id, so "create if absent" becomes "append the first event
// to this stream if it is empty", which the store enforces atomically.
func IDForKey(key string) string {
	sum := sha256.Sum256([]byte("idempotency:" + key))
	return "task_" + hex.EncodeToString(sum[:12])
}

// NewID returns a random task id for requests without an idempotency key.
func NewID() string {
	return "task_" + rand.Text()[:24]
}

// Apply folds one event into the state. It returns ErrInvalidEvent instead of
// panicking, so a broken history shows up as an error, not a crash.
func (t *Task) Apply(event Event) error {
	if t.Version == 0 {
		created, ok := event.(TaskCreated)
		if !ok {
			return fmt.Errorf("%w: first event is %s, want %s", ErrInvalidEvent, event.EventType(), TypeTaskCreated)
		}
		*t = Task{
			ID:             created.TaskID,
			IdempotencyKey: created.IdempotencyKey,
			RequestHash:    created.RequestHash,
			TraceParent:    created.TraceParent,
			Status:         StatusPending,
			Calls:          make([]CallState, len(created.Calls)),
			CreatedAt:      created.At,
			UpdatedAt:      created.At,
			Version:        1,
		}
		for i, c := range created.Calls {
			t.Calls[i] = CallState{Call: c, Status: CallPending}
		}
		return nil
	}
	if t.Status.Terminal() {
		return fmt.Errorf("%w: %s after task is %s", ErrInvalidEvent, event.EventType(), t.Status)
	}

	switch typed := event.(type) {
	case TaskCreated:
		return fmt.Errorf("%w: second %s", ErrInvalidEvent, TypeTaskCreated)
	case ToolCallStarted:
		callState, err := t.call(typed.Index)
		if err != nil {
			return err
		}
		if callState.Status == CallSucceeded || callState.Status == CallFailed {
			return fmt.Errorf("%w: call %d started after it finished", ErrInvalidEvent, typed.Index)
		}
		// A call may start twice: the first runner crashed before it
		// recorded ToolCallFinished, and a new runner retries it.
		callState.Status = CallRunning
		callState.Attempts++
		t.Status = StatusRunning
		t.UpdatedAt = typed.At
	case ToolCallFinished:
		callState, err := t.call(typed.Index)
		if err != nil {
			return err
		}
		if callState.Status != CallRunning {
			return fmt.Errorf("%w: call %d finished while %s", ErrInvalidEvent, typed.Index, callState.Status)
		}
		callState.DurationMS = typed.DurationMS
		if typed.Error != "" {
			callState.Status, callState.Error, callState.Output = CallFailed, typed.Error, nil
		} else {
			callState.Status, callState.Error, callState.Output = CallSucceeded, "", typed.Output
		}
		t.UpdatedAt = typed.At
	case TaskCompleted:
		if !t.AllCallsFinished() {
			return fmt.Errorf("%w: completed with calls still open", ErrInvalidEvent)
		}
		t.Status = StatusCompleted
		t.UpdatedAt = typed.At
	case TaskFailed:
		t.Status = StatusFailed
		t.FailReason = typed.Reason
		t.UpdatedAt = typed.At
	default:
		// Unreachable while Event is sealed; kept so a new event type
		// added without a case here fails loudly in tests.
		return fmt.Errorf("%w: unhandled %T", ErrInvalidEvent, event)
	}
	t.Version++
	return nil
}

func (t *Task) call(index int) (*CallState, error) {
	if index < 0 || index >= len(t.Calls) {
		return nil, fmt.Errorf("%w: call index %d out of range [0,%d)", ErrInvalidEvent, index, len(t.Calls))
	}
	// Return a pointer into the slice so the caller edits the element in
	// place. (Ranging "for _, c := range t.Calls" would give a copy.)
	return &t.Calls[index], nil
}

// Replay builds a Task from its full history.
func Replay(events []Event) (*Task, error) {
	var state Task
	for index, event := range events {
		if err := state.Apply(event); err != nil {
			return nil, fmt.Errorf("replay event %d: %w", index+1, err)
		}
	}
	return &state, nil
}

// PendingCalls lists the calls that still need a runner: never started, or
// started by a runner that died before recording the result.
func (t *Task) PendingCalls() []int {
	var idx []int
	for index, call := range t.Calls {
		if call.Status == CallPending || call.Status == CallRunning {
			idx = append(idx, index)
		}
	}
	return idx
}

// AllCallsFinished reports whether every call has an outcome.
func (t *Task) AllCallsFinished() bool {
	return len(t.PendingCalls()) == 0
}

// Outcome decides the closing event once all calls have finished.
func (t *Task) Outcome(now time.Time) Event {
	failed := 0
	for _, c := range t.Calls {
		if c.Status == CallFailed {
			failed++
		}
	}
	if failed == 0 {
		return TaskCompleted{At: now.UTC()}
	}
	return TaskFailed{Reason: fmt.Sprintf("%d of %d tool calls failed", failed, len(t.Calls)), At: now.UTC()}
}

// Clone returns a deep enough copy for handing state to another goroutine:
// the Calls slice is new, so editing one copy does not change the other.
func (t *Task) Clone() *Task {
	clone := *t
	clone.Calls = append([]CallState(nil), t.Calls...)
	return &clone
}
