// Package task is the domain model: a task is a batch of tool calls, and its
// whole history is a list of events. Nothing here does I/O.
//
// The write side produces events (TaskCreated, ToolCallStarted, ...). The read
// side folds those events into a Task value ("projection"). The current state
// is never stored on its own: it is always rebuilt from the events.
package task

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Event type names. They are written to storage, so they must never change:
// renaming one would make old events unreadable.
const (
	TypeTaskCreated      = "TaskCreated"
	TypeToolCallStarted  = "ToolCallStarted"
	TypeToolCallFinished = "ToolCallFinished"
	TypeTaskCompleted    = "TaskCompleted"
	TypeTaskFailed       = "TaskFailed"
)

// Event is one fact that happened to a task.
//
// The unexported method "seals" the interface: only types in this package can
// implement it, so a type switch over events can list every case.
type Event interface {
	EventType() string
	isEvent()
}

// Call is one tool invocation requested by the client.
type Call struct {
	Tool string          `json:"tool"`
	Args json.RawMessage `json:"args,omitempty"`
}

// TaskCreated is always the first event of a task.
type TaskCreated struct { //nolint:revive // event names match the stored event type
	TaskID         string    `json:"task_id"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
	RequestHash    string    `json:"request_hash"`
	Calls          []Call    `json:"calls"`
	At             time.Time `json:"at"`
	// TraceParent is the W3C trace context of the request that created the
	// task ("00-<trace id>-<span id>-01"), empty when tracing is off. A
	// worker, maybe in another process and much later, continues that
	// trace from it. Not part of RequestHash: it differs on every retry.
	TraceParent string `json:"traceparent,omitempty"`
}

// ToolCallStarted means a runner began executing Calls[Index].
type ToolCallStarted struct {
	Index int       `json:"index"`
	At    time.Time `json:"at"`
}

// ToolCallFinished records the outcome of Calls[Index]. Exactly one of
// Output and Error is set. A tool error is data, not a failure of the service.
type ToolCallFinished struct {
	Index      int             `json:"index"`
	Output     json.RawMessage `json:"output,omitempty"`
	Error      string          `json:"error,omitempty"`
	DurationMS int64           `json:"duration_ms"`
	At         time.Time       `json:"at"`
}

// TaskCompleted means every call finished without a tool error.
type TaskCompleted struct { //nolint:revive // event names match the stored event type
	At time.Time `json:"at"`
}

// TaskFailed means the task ended and at least one call failed.
type TaskFailed struct { //nolint:revive // event names match the stored event type
	Reason string    `json:"reason"`
	At     time.Time `json:"at"`
}

// EventType implements Event.
func (TaskCreated) EventType() string { return TypeTaskCreated }

// EventType implements Event.
func (ToolCallStarted) EventType() string { return TypeToolCallStarted }

// EventType implements Event.
func (ToolCallFinished) EventType() string { return TypeToolCallFinished }

// EventType implements Event.
func (TaskCompleted) EventType() string { return TypeTaskCompleted }

// EventType implements Event.
func (TaskFailed) EventType() string { return TypeTaskFailed }

func (TaskCreated) isEvent()      {}
func (ToolCallStarted) isEvent()  {}
func (ToolCallFinished) isEvent() {}
func (TaskCompleted) isEvent()    {}
func (TaskFailed) isEvent()       {}

// ErrUnknownEventType is returned by Decode for a type name it does not know.
var ErrUnknownEventType = errors.New("unknown event type")

// Encode turns an event into its stored form: a type name and a JSON body.
func Encode(event Event) (string, json.RawMessage, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return "", nil, fmt.Errorf("encode %s: %w", event.EventType(), err)
	}
	return event.EventType(), data, nil
}

// Decode is the inverse of Encode.
func Decode(eventType string, data []byte) (Event, error) {
	switch eventType {
	case TypeTaskCreated:
		return decodeAs[TaskCreated](eventType, data)
	case TypeToolCallStarted:
		return decodeAs[ToolCallStarted](eventType, data)
	case TypeToolCallFinished:
		return decodeAs[ToolCallFinished](eventType, data)
	case TypeTaskCompleted:
		return decodeAs[TaskCompleted](eventType, data)
	case TypeTaskFailed:
		return decodeAs[TaskFailed](eventType, data)
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownEventType, eventType)
	}
}

// decodeAs is a generic helper: one body for five event types.
// E is constrained to Event, so the returned value satisfies the interface.
func decodeAs[E Event](eventType string, data []byte) (Event, error) {
	var event E
	if err := json.Unmarshal(data, &event); err != nil {
		return nil, fmt.Errorf("decode %s: %w", eventType, err)
	}
	return event, nil
}
