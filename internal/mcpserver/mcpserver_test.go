package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/zima-oss/agentrelay/internal/agent"
	"github.com/zima-oss/agentrelay/internal/eventstore/memory"
	"github.com/zima-oss/agentrelay/internal/queue/inproc"
	"github.com/zima-oss/agentrelay/internal/relay"
	"github.com/zima-oss/agentrelay/internal/sandbox"
	"github.com/zima-oss/agentrelay/internal/tools"
	"github.com/zima-oss/agentrelay/internal/worker"
)

// connect starts the MCP handler on a real HTTP server and connects the
// SDK's own client to it over Streamable HTTP: the same path Claude Code uses.
func connect(t *testing.T) *mcp.ClientSession {
	t.Helper()
	return connectTraced(t, noop.NewTracerProvider().Tracer(""))
}

func connectTraced(t *testing.T, tracer trace.Tracer) *mcp.ClientSession {
	t.Helper()
	return connectWithOptions(t, tracer, nil)
}

func connectWithClock(t *testing.T, now func() time.Time) *mcp.ClientSession {
	t.Helper()
	return connectWithOptions(t, noop.NewTracerProvider().Tracer(""), now)
}

func connectWithOptions(t *testing.T, tracer trace.Tracer, now func() time.Time) *mcp.ClientSession {
	t.Helper()
	// A fake sandbox: echoes the code, and exits 1 for code "fail".
	fake := sandbox.RunnerFunc(func(_ context.Context, req sandbox.Request) (sandbox.Result, error) {
		if _, err := sandbox.Check(req); err != nil {
			return sandbox.Result{}, err
		}
		if req.Code == "fail" {
			return sandbox.Result{Stderr: "boom\n", ExitCode: 1}, nil
		}
		return sandbox.Result{Stdout: string(req.Language) + ": " + req.Code}, nil
	})
	// A fake agent: answers 42, and fails for the task "fail".
	solve := func(_ context.Context, text string) (agent.Result, error) {
		if text == "fail" {
			return agent.Result{}, errors.New("model unavailable")
		}
		return agent.Result{Outcome: agent.Answered, Answer: "42", Runs: []agent.Run{}, Turns: 1}, nil
	}
	reg, err := tools.NewRegistry(append(tools.Builtins(), tools.RunCode(fake), tools.Solve(solve))...)
	if err != nil {
		t.Fatal(err)
	}
	jobs := inproc.New()
	opts := relay.Options{Store: memory.New(), Queue: jobs, Tools: reg, PollInterval: time.Millisecond, Now: now}
	rl, err := relay.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	// A worker, as in the real server: submit_task only queues the task.
	workCtx, stopWork := context.WithCancel(context.Background())
	workDone := make(chan error, 1)
	go func() { workDone <- worker.Serve(workCtx, worker.Options{Queue: jobs, Runner: rl}) }()
	t.Cleanup(func() {
		stopWork()
		if err := <-workDone; err != nil {
			t.Error(err)
		}
	})
	srv := httptest.NewServer(Handler(NewServer(rl, "test", slog.New(slog.DiscardHandler), tracer, 0), slog.New(slog.DiscardHandler)))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "v0"}, nil)
	cs, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cs.Close() })
	return cs
}

func advancingClock() func() time.Time {
	var tick atomic.Int64
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return func() time.Time { return base.Add(time.Duration(tick.Add(1)) * time.Second) }
}

// call runs a tool and decodes its structured output into out.
func call(t *testing.T, cs *mcp.ClientSession, name string, args any, out any) *mcp.CallToolResult {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s: protocol error: %v", name, err)
	}
	if out != nil && !res.IsError {
		b, _ := json.Marshal(res.StructuredContent)
		if err := json.Unmarshal(b, out); err != nil {
			t.Fatalf("%s: decode output: %v", name, err)
		}
	}
	return res
}

func TestListsTools(t *testing.T) {
	cs := connect(t)
	res, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tl := range res.Tools {
		names = append(names, tl.Name)
		if tl.InputSchema == nil || tl.OutputSchema == nil {
			t.Errorf("%s has no schema", tl.Name)
		}
	}
	slices.Sort(names)
	if got := strings.Join(names, ","); got != "get_task,get_task_events,list_relay_tools,list_tasks,run_code,solve,submit_task" {
		t.Errorf("tools = %s", got)
	}
}

func TestSubmitGetEvents(t *testing.T) {
	cs := connect(t)

	var listed ListToolsOutput
	call(t, cs, "list_relay_tools", map[string]any{}, &listed)
	if len(listed.Tools) != 6 { // the four builtins, run_code and solve
		t.Fatalf("relay tools = %+v", listed.Tools)
	}

	args := map[string]any{
		"idempotency_key": "mcp-1",
		"calls": []map[string]any{
			{"tool": "sha256", "args": map[string]any{"text": "abc"}},
			{"tool": "sleep", "args": map[string]any{"ms": 5}},
			{"tool": "fail", "args": map[string]any{"message": "nope"}},
		},
	}
	var submitted TaskView
	if res := call(t, cs, "submit_task", args, &submitted); res.IsError {
		t.Fatalf("submit_task error: %+v", res.Content)
	}
	if !submitted.Created || submitted.Status != "pending" || len(submitted.Calls) != 3 {
		t.Fatalf("submitted = %+v; want created and pending", submitted)
	}

	// get_task with wait_s waits for the worker to finish the task.
	var done TaskView
	call(t, cs, "get_task", map[string]any{"task_id": submitted.TaskID, "wait_s": 10}, &done)
	if done.Status != "failed" || done.Calls[2].Error != "nope" || done.Calls[0].Status != "succeeded" {
		t.Fatalf("after wait = %+v", done)
	}

	// Retrying with the same key gives the same task, created=false.
	var again TaskView
	call(t, cs, "submit_task", args, &again)
	if again.Created || again.TaskID != submitted.TaskID {
		t.Errorf("retry = %+v", again)
	}

	var got TaskView
	call(t, cs, "get_task", map[string]any{"task_id": submitted.TaskID}, &got)
	if got.Version != done.Version || got.Status != "failed" {
		t.Errorf("get_task = %+v", got)
	}

	var evs EventsOutput
	call(t, cs, "get_task_events", map[string]any{"task_id": submitted.TaskID}, &evs)
	if len(evs.Events) != int(done.Version) || evs.Events[0].Type != "TaskCreated" {
		t.Errorf("events = %d, first %v", len(evs.Events), evs.Events)
	}
}

func TestListTasks(t *testing.T) {
	cs := connectWithClock(t, advancingClock())
	type seed struct {
		key, id string
		fail    bool
	}
	seeds := []seed{{key: "l1"}, {key: "l2"}, {key: "l3"}, {key: "l4", fail: true}}
	for i := range seeds {
		calls := []map[string]any{{"tool": "sha256", "args": map[string]any{"text": "x"}}}
		if seeds[i].fail {
			calls = []map[string]any{{"tool": "fail", "args": map[string]any{}}}
		}
		var submitted TaskView
		res := call(t, cs, "submit_task", map[string]any{
			"idempotency_key": seeds[i].key, "calls": calls,
		}, &submitted)
		if res.IsError {
			t.Fatalf("submit %s: %+v", seeds[i].key, res.Content)
		}
		seeds[i].id = submitted.TaskID
	}
	for _, s := range seeds {
		var done TaskView
		call(t, cs, "get_task", map[string]any{"task_id": s.id, "wait_s": 10}, &done)
		want := "completed"
		if s.fail {
			want = "failed"
		}
		if done.Status != want {
			t.Fatalf("task %s status = %s, want %s", s.key, done.Status, want)
		}
	}
	newestFirst := []string{seeds[3].id, seeds[2].id, seeds[1].id, seeds[0].id}
	check := func(name string, out ListTasksOutput, want []string, wantCursor bool) {
		t.Helper()
		got := make([]string, len(out.Tasks))
		for i, tsk := range out.Tasks {
			got[i] = tsk.TaskID
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s tasks = %v, want %v", name, got, want)
		}
		if (out.NextCursor != "") != wantCursor {
			t.Errorf("%s next_cursor = %q, want cursor %v", name, out.NextCursor, wantCursor)
		}
	}

	var first ListTasksOutput
	if res := call(t, cs, "list_tasks", map[string]any{"limit": 2}, &first); res.IsError {
		t.Fatalf("list_tasks: %+v", res.Content)
	}
	check("first page", first, newestFirst[:2], true)
	var second ListTasksOutput
	call(t, cs, "list_tasks", map[string]any{"limit": 2, "cursor": first.NextCursor}, &second)
	check("second page", second, newestFirst[2:], false)

	var completed ListTasksOutput
	call(t, cs, "list_tasks", map[string]any{"status": "completed"}, &completed)
	check("completed", completed, []string{seeds[2].id, seeds[1].id, seeds[0].id}, false)
	var failed ListTasksOutput
	call(t, cs, "list_tasks", map[string]any{"status": "failed"}, &failed)
	check("failed", failed, []string{seeds[3].id}, false)
	var pending ListTasksOutput
	call(t, cs, "list_tasks", map[string]any{"status": "pending"}, &pending)
	check("pending", pending, []string{}, false)
}

func TestBigNumbersInArgsStayExact(t *testing.T) {
	cs := connect(t)
	var v TaskView
	res := call(t, cs, "submit_task", json.RawMessage(`{"calls":[{"tool":"fail","args":{"message":"x","n":9007199254740993}}]}`), &v)
	// fail rejects the unknown field "n", so its error echoes nothing useful;
	// what matters is that the stored args kept every digit.
	if res.IsError {
		t.Fatalf("submit_task: %+v", res.Content)
	}
	if got := string(v.Calls[0].Args); got != `{"message":"x","n":9007199254740993}` {
		t.Errorf("args = %s", got)
	}
}

func TestToolErrorsAreResultsNotProtocolErrors(t *testing.T) {
	cs := connect(t)
	tests := []struct {
		name, tool string
		args       any
		want       string
	}{
		{"unknown relay tool", "submit_task", map[string]any{"calls": []map[string]any{{"tool": "rm_rf"}}}, "unknown tool"},
		{"missing task", "get_task", map[string]any{"task_id": "task_nope"}, "not found"},
		{"wait too long", "get_task", map[string]any{"task_id": "task_nope", "wait_s": 26}, "wait_s"},
		{"list limit too big", "list_tasks", map[string]any{"limit": 101}, "limit"},
		{"list bad status", "list_tasks", map[string]any{"status": "bogus"}, "status"},
		{"list bad cursor", "list_tasks", map[string]any{"cursor": "bad"}, "cursor"},
		{"schema violation", "submit_task", map[string]any{"calls": "not a list"}, "calls"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := call(t, cs, tt.tool, tt.args, nil)
			if !res.IsError {
				t.Fatalf("IsError = false, content %+v", res.Content)
			}
			text := res.Content[0].(*mcp.TextContent).Text
			if !strings.Contains(text, tt.want) {
				t.Errorf("error text %q does not contain %q", text, tt.want)
			}
		})
	}
}

func TestRunCode(t *testing.T) {
	cs := connect(t)

	var ok RunCodeOutput
	call(t, cs, "run_code", map[string]any{"language": "python", "code": "print(1)", "idempotency_key": "rc-1"}, &ok)
	if ok.Status != "completed" || ok.Stdout != "python: print(1)" || ok.ExitCode != 0 || !ok.Created || ok.TaskID == "" {
		t.Errorf("ran: %+v", ok)
	}

	// The same key returns the same run, recorded once.
	var again RunCodeOutput
	call(t, cs, "run_code", map[string]any{"language": "python", "code": "print(1)", "idempotency_key": "rc-1"}, &again)
	if again.TaskID != ok.TaskID || again.Created {
		t.Errorf("replay: %+v", again)
	}

	// A non-zero exit is the code's result: the task still completes.
	var exited RunCodeOutput
	call(t, cs, "run_code", map[string]any{"language": "node", "code": "fail"}, &exited)
	if exited.Status != "completed" || exited.ExitCode != 1 || exited.Stderr != "boom\n" {
		t.Errorf("exit 1: %+v", exited)
	}

	// Code that cannot run fails the task, and says why.
	var bad RunCodeOutput
	call(t, cs, "run_code", map[string]any{"language": "cobol", "code": "x"}, &bad)
	if bad.Status != "failed" || !strings.Contains(bad.Error, "unknown language") {
		t.Errorf("bad language: %+v", bad)
	}

	// The run is an ordinary task: its history is there.
	var events EventsOutput
	call(t, cs, "get_task_events", TaskInput{TaskID: ok.TaskID}, &events)
	if len(events.Events) != 4 { // created, call started, call finished, task completed
		t.Errorf("events = %d, want 4", len(events.Events))
	}
}

func TestMethodSpans(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	cs := connectTraced(t, provider.Tracer("test"))

	call(t, cs, "get_task", map[string]any{"task_id": "task_nope"}, nil)
	spans := map[string]sdktrace.ReadOnlySpan{}
	for _, span := range recorder.Ended() {
		spans[span.Name()] = span
	}
	got := spans["mcp tools/call get_task"]
	if got == nil {
		t.Fatalf("no span for the tool call; got %v", spans)
	}
	if got.Status().Code.String() != "Error" {
		t.Errorf("a tool error must mark the span; status %s", got.Status().Code)
	}
}

func TestSolve(t *testing.T) {
	cs := connect(t)

	var ok SolveOutput
	call(t, cs, "solve", map[string]any{"task": "what is 6*7?"}, &ok)
	if ok.Status != "completed" || ok.Outcome != agent.Answered || ok.Answer != "42" || ok.TaskID == "" {
		t.Fatalf("solve = %+v", ok)
	}

	var failed SolveOutput
	call(t, cs, "solve", map[string]any{"task": "fail"}, &failed)
	if failed.Status != "failed" || !strings.Contains(failed.Error, "model unavailable") {
		t.Fatalf("failed solve = %+v", failed)
	}
}
