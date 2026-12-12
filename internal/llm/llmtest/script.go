// Package llmtest has a scripted llm.Model for tests: it returns the
// replies it was given, in order, and records every request.
package llmtest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/zima-oss/agentrelay/internal/llm"
)

// ErrScriptDone is returned when the model is called more often than the
// script has replies: the code under test made a call the test did not expect.
var ErrScriptDone = errors.New("llmtest: no reply left in the script")

// Reply is one scripted answer: a response, or an error.
type Reply struct {
	Response llm.Response
	Err      error
}

// Script is an llm.Model that plays back replies. Safe for concurrent use.
type Script struct {
	mu       sync.Mutex
	replies  []Reply
	requests []llm.Request
}

// NewScript returns a model that answers with replies, one per call.
func NewScript(replies ...Reply) *Script {
	return &Script{replies: replies}
}

// Complete records req and returns the next reply.
func (s *Script) Complete(ctx context.Context, req llm.Request) (llm.Response, error) {
	if err := ctx.Err(); err != nil {
		return llm.Response{}, fmt.Errorf("llmtest: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Copy the messages: the caller appends to its slice after the call,
	// and the test reads what was sent at the time.
	req.Messages = slices.Clone(req.Messages)
	s.requests = append(s.requests, req)
	if len(s.replies) == 0 {
		return llm.Response{}, ErrScriptDone
	}
	next := s.replies[0]
	s.replies = s.replies[1:]
	return next.Response, next.Err
}

// Requests returns what the model was asked, oldest first.
func (s *Script) Requests() []llm.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// Says builds a final text answer.
func Says(text string) Reply {
	return Reply{Response: llm.Response{
		Blocks: []llm.Block{{Kind: llm.Text, Text: text}},
		Stop:   llm.EndTurn,
		Usage:  llm.Usage{InputTokens: 10, OutputTokens: 5},
	}}
}

// Calls builds an answer that asks for one tool call.
func Calls(id, tool, input string) Reply {
	return Reply{Response: llm.Response{
		Blocks: []llm.Block{{Kind: llm.ToolUse, ID: id, Name: tool, Input: []byte(input)}},
		Stop:   llm.StopTool,
		Usage:  llm.Usage{InputTokens: 10, OutputTokens: 5},
	}}
}
