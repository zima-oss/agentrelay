// Package agent is the loop that solves a task with a language model and
// the sandbox: the model writes code, the sandbox runs it, a failure goes
// back to the model as the tool's result, and the model tries again, up to
// a fixed number of runs.
//
// It is a manual tool-use loop over the llm port, not an SDK tool runner:
// every step goes through our own sandbox port and spans, and the bound is
// ours to set.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/zima-oss/agentrelay/internal/llm"
	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// DefaultMaxRuns bounds the sandbox runs of one Solve.
const DefaultMaxRuns = 3

// MaxTaskBytes bounds the task text.
const MaxTaskBytes = 16 << 10

// ErrBadTask marks a task the agent will not start: empty or too long.
var ErrBadTask = errors.New("bad agent task")

const runCodeTool = "run_code"

const systemPrompt = `You solve the user's task by writing a short program and running it with the run_code tool.
The program runs in a sandbox: no network, no packages beyond the standard library, a read-only file system except /tmp, and a time limit.
Make the program print the result. If a run fails, read stderr, fix the program and run it again.
You have at most %d runs. When a run printed the result, reply with the answer in one or two plain sentences and do not call the tool again.`

var runCodeSchema = json.RawMessage(fmt.Sprintf(`{
  "type": "object",
  "properties": {
    "language": {"type": "string", "enum": %s},
    "code": {"type": "string", "description": "the whole program"}
  },
  "required": ["language", "code"],
  "additionalProperties": false
}`, mustJSON(sandbox.Languages)))

func mustJSON(v any) string {
	out, err := json.Marshal(v)
	if err != nil {
		panic(err) // a programming error at start-up: the value is a constant
	}
	return string(out)
}

// Options configure an Agent.
type Options struct {
	Model   llm.Model      // required
	Runner  sandbox.Runner // required
	MaxRuns int            // default DefaultMaxRuns
	Tracer  trace.Tracer   // default: no-op
}

// Agent solves tasks. Safe for concurrent use: Solve keeps its state local.
type Agent struct {
	model   llm.Model
	runner  sandbox.Runner
	maxRuns int
	tracer  trace.Tracer
}

// New builds an Agent.
func New(opts Options) (*Agent, error) {
	if opts.Model == nil || opts.Runner == nil {
		return nil, errors.New("agent: Model and Runner are required")
	}
	if opts.MaxRuns <= 0 {
		opts.MaxRuns = DefaultMaxRuns
	}
	if opts.Tracer == nil {
		opts.Tracer = noop.NewTracerProvider().Tracer("")
	}
	return &Agent{model: opts.Model, runner: opts.Runner, maxRuns: opts.MaxRuns, tracer: opts.Tracer}, nil
}

// Run is one sandbox run the model asked for.
type Run struct {
	Language string          `json:"language,omitempty"`
	Code     string          `json:"code,omitempty"`
	Result   *sandbox.Result `json:"result,omitempty"`
	// Error is set when the run did not happen: bad input, a bad request.
	Error string `json:"error,omitempty"`
}

// Outcome says how a Solve ended.
type Outcome string

// The outcomes. Only Answered has an answer the model stands behind.
const (
	Answered  Outcome = "answered"    // the model gave its final answer
	OutOfRuns Outcome = "out_of_runs" // the model wanted another run after MaxRuns
	Refused   Outcome = "refused"     // the model declined the task
	Cut       Outcome = "cut"         // the answer hit the token limit, or stopped for another reason
)

// Result is what Solve did.
type Result struct {
	Outcome Outcome   `json:"outcome"`
	Answer  string    `json:"answer,omitempty"`
	Runs    []Run     `json:"runs"`
	Usage   llm.Usage `json:"usage"`
	Turns   int       `json:"turns"`
}

// Solve runs the loop for one task. A model or sandbox failure is an
// error; a task the model could not solve is a Result with its Outcome.
func (a *Agent) Solve(ctx context.Context, taskText string) (res Result, err error) {
	taskText = strings.TrimSpace(taskText)
	if taskText == "" || len(taskText) > MaxTaskBytes {
		return Result{}, fmt.Errorf("%w: the task must be 1..%d bytes", ErrBadTask, MaxTaskBytes)
	}
	ctx, span := a.tracer.Start(ctx, "agent.solve", trace.WithAttributes(attribute.Int("agent.max_runs", a.maxRuns)))
	defer func() {
		span.SetAttributes(attribute.String("agent.outcome", string(res.Outcome)),
			attribute.Int("agent.runs", len(res.Runs)), attribute.Int("agent.turns", res.Turns))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	req := llm.Request{
		System:   fmt.Sprintf(systemPrompt, a.maxRuns),
		Tools:    []llm.Tool{{Name: runCodeTool, Description: "Run a program in the sandbox and get its stdout, stderr and exit code.", Schema: runCodeSchema}},
		Messages: []llm.Message{{Role: llm.User, Blocks: []llm.Block{{Kind: llm.Text, Text: taskText}}}},
	}
	res.Runs = []Run{}
	for {
		resp, err := a.model.Complete(ctx, req)
		if err != nil {
			return res, fmt.Errorf("agent turn %d: %w", res.Turns+1, err)
		}
		res.Turns++
		res.Usage.InputTokens += resp.Usage.InputTokens
		res.Usage.OutputTokens += resp.Usage.OutputTokens
		// Append the answer as it came: the model checks its own turns.
		req.Messages = append(req.Messages, resp.Message())

		switch resp.Stop {
		case llm.EndTurn:
			res.Answer = resp.Text()
			res.Outcome = Answered
			if strings.TrimSpace(res.Answer) == "" {
				res.Outcome = Cut // finished without saying anything
			}
			return res, nil
		case llm.Refusal:
			res.Outcome = Refused
			return res, nil
		case llm.StopTool:
		default:
			res.Outcome, res.Answer = Cut, resp.Text()
			return res, nil
		}

		// Every tool call gets a result, all in one user message.
		var results []llm.Block
		for _, block := range resp.Blocks {
			if block.Kind != llm.ToolUse {
				continue
			}
			if len(res.Runs) >= a.maxRuns {
				res.Outcome = OutOfRuns
				return res, nil
			}
			run, result, err := a.runOne(ctx, block)
			if err != nil {
				return res, err
			}
			res.Runs = append(res.Runs, run)
			results = append(results, result)
		}
		if len(results) == 0 {
			// tool_use stop without a tool call: nothing to answer.
			res.Outcome, res.Answer = Cut, resp.Text()
			return res, nil
		}
		req.Messages = append(req.Messages, llm.Message{Role: llm.User, Blocks: results})
	}
}

// runOne runs one tool call. A problem the model can fix (bad input, a
// non-zero exit) becomes an error result for it to read; only a broken
// sandbox or a cancelled ctx stops the loop.
func (a *Agent) runOne(ctx context.Context, call llm.Block) (Run, llm.Block, error) {
	fail := func(run Run, msg string) (Run, llm.Block, error) {
		run.Error = msg
		return run, llm.Block{Kind: llm.ToolResult, ID: call.ID, Text: msg, IsError: true}, nil
	}
	if call.Name != runCodeTool {
		return fail(Run{}, fmt.Sprintf("unknown tool %q; the only tool is %s", call.Name, runCodeTool))
	}
	var input struct {
		Language string `json:"language"`
		Code     string `json:"code"`
	}
	if err := json.Unmarshal(call.Input, &input); err != nil {
		return fail(Run{}, "the input is not valid JSON: "+err.Error())
	}
	run := Run{Language: input.Language, Code: input.Code}
	result, err := a.runner.Run(ctx, sandbox.Request{Language: sandbox.Language(input.Language), Code: input.Code})
	switch {
	case errors.Is(err, sandbox.ErrBadRequest):
		return fail(run, err.Error())
	case err != nil:
		return Run{}, llm.Block{}, fmt.Errorf("agent sandbox run: %w", err)
	}
	run.Result = &result
	failed := result.ExitCode != 0 || result.TimedOut
	return run, llm.Block{Kind: llm.ToolResult, ID: call.ID, Text: describe(result), IsError: failed}, nil
}

// describe is the tool result the model reads.
func describe(result sandbox.Result) string {
	var text strings.Builder
	switch {
	case result.TimedOut:
		text.WriteString("timed out (killed at the time limit)\n")
	default:
		fmt.Fprintf(&text, "exit code %d\n", result.ExitCode)
	}
	if result.Stdout != "" {
		text.WriteString("stdout:\n" + result.Stdout + "\n")
	}
	if result.Stderr != "" {
		text.WriteString("stderr:\n" + result.Stderr + "\n")
	}
	if result.Truncated {
		text.WriteString("(output truncated)\n")
	}
	return text.String()
}
