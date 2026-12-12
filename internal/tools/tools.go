// Package tools holds the tools a task can call, and a registry to find them.
//
// These are the relay's own tools (the work a task does), not MCP tools.
// The MCP server exposes task operations; a task then runs these tools.
// run_code and solve reach the sandbox through the same Func signature.
package tools

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Func runs a tool. The contract:
//   - return soon after ctx is done;
//   - the output is a JSON object;
//   - it may run more than once for the same call (at-least-once): a run
//     interrupted by a crash or shutdown is retried, so side effects must be
//     idempotent or harmless to repeat.
type Func func(ctx context.Context, args json.RawMessage) (json.RawMessage, error)

// Tool is a named Func with a description for clients.
type Tool struct {
	Name        string
	Description string
	// Args is a short human hint for the arguments, e.g. `{"text": string}`.
	Args string
	Run  Func
	// Timeout is how long a task with this tool may run; 0 means the
	// relay's TaskTimeout. A longer one wins: a task gets the largest
	// timeout among its calls' tools.
	Timeout time.Duration
}

// ErrUnknownTool is returned for a name the registry does not have.
var ErrUnknownTool = errors.New("unknown tool")

// Registry maps names to tools. It is filled once in NewRegistry and never
// changed after, so many goroutines can read it without a mutex.
type Registry struct {
	byName map[string]Tool
}

// NewRegistry builds a registry and rejects duplicate or empty names.
func NewRegistry(builtins ...Tool) (*Registry, error) {
	reg := &Registry{byName: make(map[string]Tool, len(builtins))}
	for _, tool := range builtins {
		if tool.Name == "" || tool.Run == nil {
			return nil, fmt.Errorf("tools: tool %q has no name or no Run", tool.Name)
		}
		if _, dup := reg.byName[tool.Name]; dup {
			return nil, fmt.Errorf("tools: duplicate tool %q", tool.Name)
		}
		reg.byName[tool.Name] = tool
	}
	return reg, nil
}

// Has reports whether a tool exists.
func (r *Registry) Has(name string) bool {
	_, ok := r.byName[name]
	return ok
}

// Timeout returns a tool's own timeout, 0 when it has none or is unknown.
func (r *Registry) Timeout(name string) time.Duration {
	return r.byName[name].Timeout
}

// List returns all tools sorted by name.
func (r *Registry) List() []Tool {
	out := make([]Tool, 0, len(r.byName))
	for _, t := range r.byName {
		out = append(out, t)
	}
	// Map iteration order is random in Go; sort for stable output.
	slices.SortFunc(out, func(a, b Tool) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// Call runs the named tool. A panic inside the tool becomes an error, so
// one bad tool cannot take down the whole process.
func (r *Registry) Call(ctx context.Context, name string, args json.RawMessage) (out json.RawMessage, err error) {
	tool, ok := r.byName[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownTool, name)
	}
	defer func() {
		if p := recover(); p != nil {
			out, err = nil, fmt.Errorf("tool %s panicked: %v", name, p)
		}
	}()
	return tool.Run(ctx, args)
}

// Builtins returns the tools shipped with the relay.
func Builtins() []Tool {
	return []Tool{
		{
			Name:        "sha256",
			Description: "SHA-256 of a text, hex encoded.",
			Args:        `{"text": string}`,
			Run: typed(func(_ context.Context, input struct {
				Text string `json:"text"`
			}) (any, error) {
				sum := sha256.Sum256([]byte(input.Text))
				return map[string]string{"sha256": hex.EncodeToString(sum[:])}, nil
			}),
		},
		{
			Name:        "text_stats",
			Description: "Counts characters (runes), bytes, words and lines of a text.",
			Args:        `{"text": string}`,
			Run: typed(func(_ context.Context, input struct {
				Text string `json:"text"`
			}) (any, error) {
				return TextStats(input.Text), nil
			}),
		},
		{
			Name:        "sleep",
			Description: "Waits for ms milliseconds (max 10000), then returns. Stops early if the task is cancelled. Useful to see calls run in parallel.",
			Args:        `{"ms": int}`,
			Run: typed(func(ctx context.Context, input struct {
				MS int `json:"ms"`
			}) (any, error) {
				if input.MS < 0 || input.MS > 10_000 {
					return nil, fmt.Errorf("ms must be in 0..10000, got %d", input.MS)
				}
				// time.NewTimer + Stop instead of time.After: the timer is
				// released right away if ctx wins the select.
				timer := time.NewTimer(time.Duration(input.MS) * time.Millisecond)
				defer timer.Stop()
				select {
				case <-timer.C:
					return map[string]int{"slept_ms": input.MS}, nil
				case <-ctx.Done():
					return nil, fmt.Errorf("sleep interrupted: %w", ctx.Err())
				}
			}),
		},
		{
			Name:        "fail",
			Description: "Always fails with the given message. Useful to see how a failed call is recorded.",
			Args:        `{"message": string}`,
			Run: typed(func(_ context.Context, input struct {
				Message string `json:"message"`
			}) (any, error) {
				if input.Message == "" {
					input.Message = "failed on purpose"
				}
				return nil, errors.New(input.Message)
			}),
		},
	}
}

// Stats is the output of text_stats.
type Stats struct {
	Chars int `json:"chars"`
	Bytes int `json:"bytes"`
	Words int `json:"words"`
	Lines int `json:"lines"`
}

// TextStats counts runes, bytes, words and lines. A Go string is bytes;
// len(text) counts bytes, utf8.RuneCountInString counts characters.
func TextStats(text string) Stats {
	stats := Stats{Chars: utf8.RuneCountInString(text), Bytes: len(text), Words: len(strings.FieldsFunc(text, unicode.IsSpace))}
	if text != "" {
		stats.Lines = strings.Count(text, "\n") + 1
		if strings.HasSuffix(text, "\n") {
			stats.Lines-- // "a\n" is one line, not two
		}
	}
	return stats
}

// typed adapts a function with a typed input to Func: it decodes the args
// strictly (unknown fields are an error) and encodes the output.
// Input is a type parameter, so each tool gets its own input struct without
// repeating the JSON plumbing.
func typed[Input any](run func(context.Context, Input) (any, error)) Func {
	return func(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
		var input Input
		if len(bytes.TrimSpace(raw)) > 0 {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&input); err != nil {
				return nil, fmt.Errorf("bad args: %w", err)
			}
		}
		out, err := run(ctx, input)
		if err != nil {
			return nil, err
		}
		return json.Marshal(out)
	}
}
