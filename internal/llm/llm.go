// Package llm is the port for a language model: given a conversation and
// the tools it may call, the model answers with text and tool calls.
//
// The types are the relay's own, not a vendor SDK's, so the agent and its
// tests do not depend on one provider. Adapters live in sub-packages:
// anthropic (the Claude API) and, for tests, the scripted fake in llmtest.
package llm

import (
	"context"
	"encoding/json"
	"errors"
)

// Role says who wrote a message.
type Role string

// The two roles of a conversation. Tool results are sent as a user message.
const (
	User      Role = "user"
	Assistant Role = "assistant"
)

// Kind is the kind of a content block.
type Kind string

// The block kinds the agent reads and writes. A model may return other
// kinds (thinking, for one); they come back as Other and stay in the
// assistant message's Native form, so they are sent back unchanged.
const (
	Text       Kind = "text"
	ToolUse    Kind = "tool_use"
	ToolResult Kind = "tool_result"
	Other      Kind = "other"
)

// Block is one piece of a message.
type Block struct {
	Kind Kind
	Text string // Text; for ToolResult, the result's content
	// ID names a ToolUse; a ToolResult carries the ID it answers.
	ID string
	// Name and Input are the tool and its JSON arguments of a ToolUse.
	Name  string
	Input json.RawMessage
	// IsError marks a ToolResult that reports a failure.
	IsError bool
}

// Message is one turn of the conversation.
type Message struct {
	Role   Role
	Blocks []Block
	// Native is the adapter's own form of an assistant message it returned
	// (Response.Message sets it). An adapter that finds it sends it as is:
	// some models check that their earlier turns come back unchanged.
	Native any
}

// Tool is a tool the model may call: a name, what it does, and the JSON
// Schema of its input.
type Tool struct {
	Name        string
	Description string
	Schema      json.RawMessage
}

// Request is one call to the model.
type Request struct {
	System    string
	Messages  []Message
	Tools     []Tool
	MaxTokens int // 0: the adapter's default
}

// StopReason says why the model stopped.
type StopReason string

// The stop reasons the agent acts on. Anything else is passed through as is.
const (
	EndTurn   StopReason = "end_turn"   // the model finished its answer
	StopTool  StopReason = "tool_use"   // the model wants its tool calls run
	MaxTokens StopReason = "max_tokens" // the answer was cut at MaxTokens
	Refusal   StopReason = "refusal"    // the model declined the request
)

// Usage counts tokens, for cost and traces.
type Usage struct {
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
}

// Response is the model's answer.
type Response struct {
	Blocks []Block
	Stop   StopReason
	Usage  Usage
	// Native is the adapter's own form of the answer as an assistant
	// message; Message carries it into the next request.
	Native any
}

// Message turns the answer into the assistant message to append to the
// conversation, unchanged.
func (r Response) Message() Message {
	return Message{Role: Assistant, Blocks: r.Blocks, Native: r.Native}
}

// Text joins the response's text blocks.
func (r Response) Text() string {
	var out []byte
	for _, block := range r.Blocks {
		if block.Kind == Text {
			if len(out) > 0 {
				out = append(out, '\n')
			}
			out = append(out, block.Text...)
		}
	}
	return string(out)
}

// ErrBadRequest marks a request the model provider rejected as malformed
// or not allowed (HTTP 400, 403, 404, 413, 422): retrying it will not help.
var ErrBadRequest = errors.New("model rejected the request")

// ErrUnavailable marks a failure that may pass: rate limits, overload, a
// network error. The adapter has already retried; the caller may try later.
var ErrUnavailable = errors.New("model unavailable")

// ErrAuth marks a bad or missing credential (HTTP 401) or a billing problem.
var ErrAuth = errors.New("model credentials rejected")

// Model is a language model. The contract:
//   - Complete returns soon after ctx is done, with an error wrapping ctx's;
//   - provider failures wrap ErrBadRequest, ErrUnavailable or ErrAuth;
//   - a refusal is a Response with Stop == Refusal, not an error.
type Model interface {
	Complete(ctx context.Context, req Request) (Response, error)
}
