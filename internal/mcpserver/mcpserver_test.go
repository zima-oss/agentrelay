package mcpserver

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/relay"
	"github.com/zima-oss/agentrelay/internal/tools"
)

// connect starts the MCP handler on a real HTTP server and connects the
// SDK's own client to it over Streamable HTTP: the same path Claude Code uses.
func connect(t *testing.T) *mcp.ClientSession {
	t.Helper()
	reg, err := tools.NewRegistry(tools.Builtins()...)
	if err != nil {
		t.Fatal(err)
	}
	rl, err := relay.New(relay.Options{Store: eventstore.NewMemory(), Tools: reg})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(Handler(NewServer(rl, "test", slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler)))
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

func TestListsFourTools(t *testing.T) {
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
	if got := strings.Join(names, ","); got != "get_task,get_task_events,list_relay_tools,submit_task" {
		t.Errorf("tools = %s", got)
	}
}

func TestSubmitGetEvents(t *testing.T) {
	cs := connect(t)

	var listed ListToolsOutput
	call(t, cs, "list_relay_tools", map[string]any{}, &listed)
	if len(listed.Tools) != 4 {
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
	if !submitted.Created || submitted.Status != "failed" || len(submitted.Calls) != 3 {
		t.Fatalf("submitted = %+v", submitted)
	}
	if submitted.Calls[2].Error != "nope" || submitted.Calls[0].Status != "succeeded" {
		t.Errorf("calls = %+v", submitted.Calls)
	}

	// Retrying with the same key gives the same task, created=false.
	var again TaskView
	call(t, cs, "submit_task", args, &again)
	if again.Created || again.TaskID != submitted.TaskID {
		t.Errorf("retry = %+v", again)
	}

	var got TaskView
	call(t, cs, "get_task", map[string]any{"task_id": submitted.TaskID}, &got)
	if got.Version != submitted.Version || got.Status != "failed" {
		t.Errorf("get_task = %+v", got)
	}

	var evs EventsOutput
	call(t, cs, "get_task_events", map[string]any{"task_id": submitted.TaskID}, &evs)
	if len(evs.Events) != int(submitted.Version) || evs.Events[0].Type != "TaskCreated" {
		t.Errorf("events = %d, first %v", len(evs.Events), evs.Events)
	}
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
