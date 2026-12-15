// Package mcpserver exposes the relay as an MCP server (Model Context
// Protocol), using the official Go SDK. An agent such as Claude Code
// connects over Streamable HTTP and gets these tools:
//
//	list_relay_tools  what a task can run
//	submit_task       create a task of N tool calls; returns at once, a worker runs them
//	get_task          task state, rebuilt from its events; can wait for the end
//	get_task_events   the raw event history
//	list_tasks        tasks newest first, with a status filter and cursor pagination
//	run_code          run one snippet in the sandbox, as a one-call task
//	                  (only when the relay has the run_code tool)
//	solve             a model writes and runs code until it has the answer,
//	                  as a one-call task (only with a Claude API key)
package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/zima-oss/agentrelay/internal/agent"
	"github.com/zima-oss/agentrelay/internal/relay"
	"github.com/zima-oss/agentrelay/internal/sandbox"
	"github.com/zima-oss/agentrelay/internal/task"
	"github.com/zima-oss/agentrelay/internal/tools"
)

const instructions = `agentrelay runs batches of tool calls as durable tasks.
Call list_relay_tools to see what a task can run, then submit_task with all
independent calls at once: they run in parallel and every step is recorded.
submit_task returns at once with a pending task; get_task with wait_s waits
for it to finish. list_tasks lists tasks newest first and can filter by status.
run_code runs one snippet and waits for its output.
Pass an idempotency_key when you may retry: the same key returns the same
task instead of running the calls again.`

// NewServer builds the MCP server with its tools registered. tracer makes
// one span per MCP method ("mcp tools/call run_code").
//
// runCodeWait is how long run_code waits for its task before it answers
// with the task still open: 0 means sandbox.MaxTimeout+10s, enough for a
// local container. A Fargate task needs about a minute to start.
func NewServer(rel *relay.Relay, version string, log *slog.Logger, tracer trace.Tracer, runCodeWait time.Duration) *mcp.Server {
	server := mcp.NewServer(
		&mcp.Implementation{Name: "agentrelay", Version: version},
		&mcp.ServerOptions{Instructions: instructions},
	)
	server.AddReceivingMiddleware(traceMethods(tracer))
	if runCodeWait <= 0 {
		runCodeWait = sandbox.MaxTimeout + 10*time.Second
	}
	hdl := &handlers{relay: rel, log: log, runCodeWait: runCodeWait}

	// mcp.AddTool is generic: the SDK derives the JSON Schema of the input
	// and output from the Go types (field names from `json` tags,
	// descriptions from `jsonschema` tags) and validates input before our
	// handler runs.
	mcp.AddTool(server, &mcp.Tool{
		Name:        "list_relay_tools",
		Description: "List the tools a task can call, with their argument shapes.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
	}, hdl.listTools)
	mcp.AddTool(server, &mcp.Tool{
		Name: "submit_task",
		Description: "Create a task from a list of tool calls. It returns at once with the task pending; " +
			"a worker runs the calls in parallel (bounded). Use get_task with wait_s for the outputs. " +
			"A failing call does not stop the others.",
		Annotations:  &mcp.ToolAnnotations{IdempotentHint: true},
		InputSchema:  schemaFor[SubmitInput](objectSchema),
		OutputSchema: schemaFor[TaskView](anySchema),
	}, hdl.submit)
	mcp.AddTool(server, &mcp.Tool{
		Name:         "get_task",
		Description:  "Get a task's state, rebuilt from its event history. With wait_s, wait up to that many seconds for the task to finish first.",
		Annotations:  &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		OutputSchema: schemaFor[TaskView](anySchema),
	}, hdl.get)
	mcp.AddTool(server, &mcp.Tool{
		Name:         "get_task_events",
		Description:  "Get a task's raw event history (TaskCreated, ToolCallStarted, ...), oldest first.",
		Annotations:  &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		OutputSchema: schemaFor[EventsOutput](anySchema),
	}, hdl.events)
	mcp.AddTool(server, &mcp.Tool{
		Name:         "list_tasks",
		Description:  "List tasks, newest first. Optional status filter and cursor pagination with limit and cursor.",
		Annotations:  &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		OutputSchema: schemaFor[ListTasksOutput](anySchema),
	}, hdl.list)
	if rel.Tools().Has(tools.RunCodeName) {
		mcp.AddTool(server, &mcp.Tool{
			Name: "run_code",
			Description: "Run one snippet of Python or Node in an isolated sandbox (no network, read-only file " +
				"system except /tmp, limited memory and CPU) and return stdout, stderr and the exit code. " +
				"The run is recorded as a task with one run_code call; see it with get_task_events.",
			Annotations:  &mcp.ToolAnnotations{IdempotentHint: true, OpenWorldHint: new(false)},
			OutputSchema: schemaFor[RunCodeOutput](anySchema),
		}, hdl.runCode)
	}
	if rel.Tools().Has(tools.SolveName) {
		mcp.AddTool(server, &mcp.Tool{
			Name: "solve",
			Description: "Solve a task by computation: a language model writes a Python or Node program, runs it in " +
				"the sandbox, reads any error and fixes the program, for a few runs at most. Returns the answer and every " +
				"run. Takes up to a few minutes; recorded as a task with one solve call. If the status is not completed " +
				"or failed, poll get_task with the task_id instead of calling solve again; pass an idempotency_key so a " +
				"retry does not pay for a second solve.",
			Annotations:  &mcp.ToolAnnotations{OpenWorldHint: new(true)},
			OutputSchema: schemaFor[SolveOutput](anySchema),
		}, hdl.solve)
	}
	return server
}

// traceMethods is SDK middleware: it wraps every incoming MCP method in a
// span. The HTTP span alone says only "POST /mcp"; this one says which
// method and which tool, and the relay's spans nest under it.
func traceMethods(tracer trace.Tracer) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			name := "mcp " + method
			attrs := []attribute.KeyValue{attribute.String("mcp.method", method)}
			if call, ok := req.(*mcp.CallToolRequest); ok && call.Params != nil {
				name += " " + call.Params.Name
				attrs = append(attrs, attribute.String("mcp.tool", call.Params.Name))
			}
			ctx, span := tracer.Start(ctx, name, trace.WithAttributes(attrs...))
			defer span.End()
			result, err := next(ctx, method, req)
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			} else if toolResult, ok := result.(*mcp.CallToolResult); ok && toolResult.IsError {
				span.SetStatus(codes.Error, "tool returned an error")
			}
			return result, err
		}
	}
}

// Handler serves MCP over Streamable HTTP.
//
// Stateless: every POST is self-contained, no Mcp-Session-Id. That is what
// a Lambda deployment needs, because two requests may land on two
// different Lambda instances. The cost: the server cannot call the client
// back (sampling, elicitation), which these tools do not need.
func Handler(server *mcp.Server, log *slog.Logger) http.Handler {
	streamable := mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true, Logger: log},
	)
	return logMethods(streamable, log)
}

// logMethods logs the JSON-RPC method of each MCP request at debug level
// (AGENTRELAY_LOG_LEVEL=debug). The HTTP log line alone shows only
// "POST /mcp", which hides whether it was initialize, tools/list or a call.
// It reads the body and puts an identical copy back for the real handler.
func logMethods(next http.Handler, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && log.Enabled(r.Context(), slog.LevelDebug) {
			// MaxBytesReader, not LimitReader: an oversized body becomes an
			// error (413) instead of being cut silently and passed on.
			body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, mcp.DefaultMaxRequestBodyBytes))
			_ = r.Body.Close() // fully read above; a close error changes nothing
			if err != nil {
				http.Error(w, "request body too large or unreadable", http.StatusRequestEntityTooLarge)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			var msg struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params struct {
					Name string `json:"name"`
				} `json:"params"`
			}
			_ = json.Unmarshal(body, &msg) // batches or junk: log what we got
			log.DebugContext(r.Context(), "mcp message", "method", msg.Method,
				"id", string(msg.ID), "tool", msg.Params.Name)
		}
		next.ServeHTTP(w, r)
	})
}

// JSON values we pass through untouched are json.RawMessage: the exact bytes
// the client sent (no float64 rounding of big numbers). Left alone, schema
// inference would describe a RawMessage ([]byte) as an array of integers,
// so schemaFor tells it what the bytes really are.
var (
	objectSchema = &jsonschema.Schema{Type: "object"} // tool args
	anySchema    = &jsonschema.Schema{}               // any JSON value
)

func schemaFor[Shape any](raw *jsonschema.Schema) *jsonschema.Schema {
	schema, err := jsonschema.For[Shape](&jsonschema.ForOptions{
		TypeSchemas: map[reflect.Type]*jsonschema.Schema{reflect.TypeFor[json.RawMessage](): raw},
	})
	if err != nil {
		panic(fmt.Sprintf("mcpserver: schema for %T: %v", *new(Shape), err)) // a programming error, found at start-up
	}
	return schema
}

type handlers struct {
	relay       *relay.Relay
	log         *slog.Logger
	runCodeWait time.Duration
}

// ---- inputs and outputs (their Go types are the MCP schemas) ----

// RelayTool describes one tool a task can call, as list_relay_tools returns it.
type RelayTool struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Args        string `json:"args" jsonschema:"shape of the args object"`
}

// ListToolsOutput is the result of list_relay_tools.
type ListToolsOutput struct {
	Tools []RelayTool `json:"tools"`
}

// CallInput is one tool call inside a submit_task request.
type CallInput struct {
	Tool string          `json:"tool" jsonschema:"name of a relay tool, see list_relay_tools"`
	Args json.RawMessage `json:"args,omitempty" jsonschema:"arguments object for the tool"`
}

// SubmitInput is the input of submit_task.
type SubmitInput struct {
	IdempotencyKey string      `json:"idempotency_key,omitempty" jsonschema:"optional; reusing a key returns the earlier task instead of running again"`
	Calls          []CallInput `json:"calls" jsonschema:"tool calls to run in parallel, 1 to 32"`
}

// TaskInput is the input of get_task_events.
type TaskInput struct {
	TaskID string `json:"task_id" jsonschema:"task id returned by submit_task"`
}

// maxWait caps get_task's wait_s: long enough for most tasks, short enough
// for MCP clients' request timeouts.
const maxWait = 25 * time.Second

// GetTaskInput is the input of get_task.
type GetTaskInput struct {
	TaskID string `json:"task_id" jsonschema:"task id returned by submit_task"`
	WaitS  int    `json:"wait_s,omitempty" jsonschema:"wait up to this many seconds (0 to 25) for the task to finish; 0 returns at once"`
}

// CallView is the MCP shape of task.CallState.
type CallView struct {
	Tool       string          `json:"tool"`
	Args       json.RawMessage `json:"args,omitempty"`
	Status     string          `json:"status"`
	Attempts   int             `json:"attempts"`
	Output     json.RawMessage `json:"output,omitempty"`
	Error      string          `json:"error,omitempty"`
	DurationMS int64           `json:"duration_ms"`
}

// TaskView is the MCP shape of task.Task.
type TaskView struct {
	TaskID     string     `json:"task_id"`
	Status     string     `json:"status"`
	Created    bool       `json:"created" jsonschema:"false when an earlier request with the same idempotency key made this task"`
	FailReason string     `json:"fail_reason,omitempty"`
	Calls      []CallView `json:"calls"`
	Version    int64      `json:"version" jsonschema:"number of events in the task's history"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
}

// EventView is one recorded event in get_task_events.
type EventView struct {
	Version    int64           `json:"version"`
	Type       string          `json:"type"`
	Data       json.RawMessage `json:"data"`
	RecordedAt time.Time       `json:"recorded_at"`
}

// EventsOutput is the result of get_task_events.
type EventsOutput struct {
	TaskID string      `json:"task_id"`
	Events []EventView `json:"events"`
}

// ListTasksInput is the input of list_tasks.
type ListTasksInput struct {
	Status string `json:"status,omitempty" jsonschema:"optional task status filter: pending, running, completed or failed"`
	Limit  int    `json:"limit,omitempty" jsonschema:"how many tasks to return, 1 to 100; default 20"`
	Cursor string `json:"cursor,omitempty" jsonschema:"next_cursor from the previous page; omit for the newest tasks"`
}

// ListTasksOutput is the result of list_tasks.
type ListTasksOutput struct {
	Tasks      []TaskView `json:"tasks"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

// RunCodeInput is the input of run_code.
type RunCodeInput struct {
	Language       string `json:"language" jsonschema:"python or node"`
	Code           string `json:"code" jsonschema:"the program; it reads nothing from stdin"`
	TimeoutS       int    `json:"timeout_s,omitempty" jsonschema:"seconds before the run is killed, 1 to 20; default 10"`
	IdempotencyKey string `json:"idempotency_key,omitempty" jsonschema:"optional; reusing a key returns the earlier run instead of running again"`
}

// RunCodeOutput is the result of run_code: the task that recorded the run
// and, when the sandbox ran the code, what it printed and how it exited.
type RunCodeOutput struct {
	TaskID  string `json:"task_id"`
	Status  string `json:"status" jsonschema:"task status: completed when the code ran (whatever its exit code), failed when it could not run"`
	Created bool   `json:"created" jsonschema:"false when an earlier request with the same idempotency key made this task"`
	sandbox.Result
	Error string `json:"error,omitempty" jsonschema:"why the code could not run (bad request, sandbox unavailable, task timeout)"`
}

// SolveInput is the input of solve.
type SolveInput struct {
	Task           string `json:"task" jsonschema:"what to compute, in plain words"`
	IdempotencyKey string `json:"idempotency_key,omitempty" jsonschema:"optional; reusing a key returns the earlier solve instead of paying for a new one"`
}

// SolveOutput is the result of solve: the task that recorded it and, when
// the loop ran, its outcome, answer and runs.
type SolveOutput struct {
	TaskID  string `json:"task_id"`
	Status  string `json:"status" jsonschema:"task status: completed when the loop ran (whatever its outcome), failed when it could not"`
	Created bool   `json:"created"`
	agent.Result
	Error string `json:"error,omitempty" jsonschema:"why the loop could not run (model or sandbox unavailable, task timeout)"`
}

// ---- handlers ----
//
// Returning a non-nil error from a typed handler makes the SDK send a tool
// result with isError=true and the error text, which the model can read and
// react to (for example, fix a tool name). It is not a protocol failure.

func (h *handlers) listTools(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, ListToolsOutput, error) {
	var out ListToolsOutput
	for _, t := range h.relay.Tools().List() {
		out.Tools = append(out.Tools, RelayTool{Name: t.Name, Description: t.Description, Args: t.Args})
	}
	return nil, out, nil
}

func (h *handlers) submit(ctx context.Context, _ *mcp.CallToolRequest, input SubmitInput) (*mcp.CallToolResult, TaskView, error) {
	calls := make([]task.Call, len(input.Calls))
	for index, call := range input.Calls {
		calls[index] = task.Call{Tool: call.Tool, Args: call.Args}
	}
	tsk, created, err := h.relay.Submit(ctx, relay.SubmitRequest{IdempotencyKey: input.IdempotencyKey, Calls: calls})
	if err != nil {
		return nil, TaskView{}, h.clientError(ctx, err)
	}
	result := view(tsk)
	result.Created = created
	return nil, result, nil
}

// runCode submits a task with one run_code call, so a code run is durable
// and visible in the event history like any other task.
func (h *handlers) runCode(ctx context.Context, _ *mcp.CallToolRequest, input RunCodeInput) (*mcp.CallToolResult, RunCodeOutput, error) {
	args, err := json.Marshal(tools.RunCodeArgs{Language: input.Language, Code: input.Code, TimeoutS: input.TimeoutS})
	if err != nil {
		return nil, RunCodeOutput{}, fmt.Errorf("encode args: %w", err)
	}
	tsk, created, err := h.relay.Submit(ctx, relay.SubmitRequest{
		IdempotencyKey: input.IdempotencyKey,
		Calls:          []task.Call{{Tool: tools.RunCodeName, Args: args}},
	})
	if err != nil {
		return nil, RunCodeOutput{}, h.clientError(ctx, err)
	}
	// The sandbox bounds the run (sandbox.MaxTimeout); waiting a little
	// longer covers the queue and the container start. If the task is still
	// open after that, the answer says so and get_task can pick it up.
	waitCtx, cancel := context.WithTimeout(ctx, h.runCodeWait)
	defer cancel()
	if tsk, err = h.relay.Wait(waitCtx, tsk.ID); err != nil {
		return nil, RunCodeOutput{}, h.clientError(ctx, err)
	}
	out := RunCodeOutput{TaskID: tsk.ID, Status: string(tsk.Status), Created: created, Error: tsk.FailReason}
	call := tsk.Calls[0]
	if call.Error != "" {
		out.Error = call.Error
	}
	if len(call.Output) > 0 {
		if err := json.Unmarshal(call.Output, &out.Result); err != nil {
			return nil, RunCodeOutput{}, h.clientError(ctx, fmt.Errorf("decode run_code output of task %s: %w", tsk.ID, err))
		}
	}
	return nil, out, nil
}

func (h *handlers) solve(ctx context.Context, _ *mcp.CallToolRequest, input SolveInput) (*mcp.CallToolResult, SolveOutput, error) {
	args, err := json.Marshal(tools.SolveArgs{Task: input.Task})
	if err != nil {
		return nil, SolveOutput{}, fmt.Errorf("encode args: %w", err)
	}
	tsk, created, err := h.relay.Submit(ctx, relay.SubmitRequest{
		IdempotencyKey: input.IdempotencyKey,
		Calls:          []task.Call{{Tool: tools.SolveName, Args: args}},
	})
	if err != nil {
		return nil, SolveOutput{}, h.clientError(ctx, err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, tools.SolveTimeout+10*time.Second)
	defer cancel()
	if tsk, err = h.relay.Wait(waitCtx, tsk.ID); err != nil {
		return nil, SolveOutput{}, h.clientError(ctx, err)
	}
	out := SolveOutput{TaskID: tsk.ID, Status: string(tsk.Status), Created: created, Error: tsk.FailReason}
	call := tsk.Calls[0]
	if call.Error != "" {
		out.Error = call.Error
	}
	if len(call.Output) > 0 {
		if err := json.Unmarshal(call.Output, &out.Result); err != nil {
			return nil, SolveOutput{}, h.clientError(ctx, fmt.Errorf("decode solve output of task %s: %w", tsk.ID, err))
		}
	}
	return nil, out, nil
}

func (h *handlers) get(ctx context.Context, _ *mcp.CallToolRequest, input GetTaskInput) (*mcp.CallToolResult, TaskView, error) {
	wait := time.Duration(input.WaitS) * time.Second
	if wait < 0 || wait > maxWait {
		return nil, TaskView{}, fmt.Errorf("%w: wait_s must be 0..%d", task.ErrInvalidRequest, int(maxWait.Seconds()))
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	tsk, err := h.relay.Wait(waitCtx, input.TaskID)
	if err != nil {
		return nil, TaskView{}, h.clientError(ctx, err)
	}
	return nil, view(tsk), nil
}

func (h *handlers) events(ctx context.Context, _ *mcp.CallToolRequest, input TaskInput) (*mcp.CallToolResult, EventsOutput, error) {
	recs, err := h.relay.Events(ctx, input.TaskID)
	if err != nil {
		return nil, EventsOutput{}, h.clientError(ctx, err)
	}
	out := EventsOutput{TaskID: input.TaskID, Events: make([]EventView, len(recs))}
	for i, r := range recs {
		out.Events[i] = EventView{Version: r.Version, Type: r.Type, Data: r.Data, RecordedAt: r.RecordedAt}
	}
	return nil, out, nil
}

func (h *handlers) list(ctx context.Context, _ *mcp.CallToolRequest, input ListTasksInput) (*mcp.CallToolResult, ListTasksOutput, error) {
	result, err := h.relay.List(ctx, relay.ListRequest{
		Limit:  input.Limit,
		Cursor: input.Cursor,
		Status: task.Status(input.Status),
	})
	if err != nil {
		return nil, ListTasksOutput{}, h.clientError(ctx, err)
	}
	out := ListTasksOutput{Tasks: make([]TaskView, len(result.Tasks)), NextCursor: result.NextCursor}
	for index, tsk := range result.Tasks {
		out.Tasks[index] = view(tsk)
	}
	return nil, out, nil
}

// clientError passes errors the model can act on (bad request, unknown
// task, key reuse, shutdown) and hides the rest, like the HTTP API does:
// internal details (file paths, store errors) go to the log only.
func (h *handlers) clientError(ctx context.Context, err error) error {
	for _, known := range []error{task.ErrInvalidRequest, tools.ErrUnknownTool, relay.ErrNotFound,
		relay.ErrIdempotencyMismatch, relay.ErrShuttingDown} {
		if errors.Is(err, known) {
			return err
		}
	}
	h.log.ErrorContext(ctx, "mcp tool failed", "err", err)
	return errors.New("internal error")
}

func view(tsk *task.Task) TaskView {
	result := TaskView{
		TaskID: tsk.ID, Status: string(tsk.Status), FailReason: tsk.FailReason,
		Version: tsk.Version, CreatedAt: tsk.CreatedAt, UpdatedAt: tsk.UpdatedAt,
		Calls: make([]CallView, len(tsk.Calls)),
	}
	for index, call := range tsk.Calls {
		result.Calls[index] = CallView{
			Tool: call.Tool, Args: call.Args, Status: string(call.Status), Attempts: call.Attempts,
			Output: call.Output, Error: call.Error, DurationMS: call.DurationMS,
		}
	}
	return result
}
