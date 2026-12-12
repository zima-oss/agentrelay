package agent

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zima-oss/agentrelay/internal/llm"
	"github.com/zima-oss/agentrelay/internal/llm/llmtest"
	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// fakeRunner fails code containing "boom" and prints 42 otherwise.
func fakeRunner(runs *atomic.Int32) sandbox.Runner {
	return sandbox.RunnerFunc(func(_ context.Context, req sandbox.Request) (sandbox.Result, error) {
		runs.Add(1)
		if _, err := sandbox.Check(req); err != nil {
			return sandbox.Result{}, err
		}
		if strings.Contains(req.Code, "boom") {
			return sandbox.Result{ExitCode: 1, Stderr: "NameError: name 'boom' is not defined"}, nil
		}
		return sandbox.Result{Stdout: "42\n"}, nil
	})
}

func newAgent(t *testing.T, model llm.Model, runner sandbox.Runner, maxRuns int) *Agent {
	t.Helper()
	agent, err := New(Options{Model: model, Runner: runner, MaxRuns: maxRuns})
	if err != nil {
		t.Fatal(err)
	}
	return agent
}

func TestFixesAfterAFailedRun(t *testing.T) {
	model := llmtest.NewScript(
		llmtest.Calls("t1", "run_code", `{"language":"python","code":"print(boom)"}`),
		llmtest.Calls("t2", "run_code", `{"language":"python","code":"print(6*7)"}`),
		llmtest.Says("The answer is 42."),
	)
	var runs atomic.Int32
	res, err := newAgent(t, model, fakeRunner(&runs), 3).Solve(context.Background(), "what is 6*7?")
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != Answered || res.Answer != "The answer is 42." || len(res.Runs) != 2 || res.Turns != 3 {
		t.Fatalf("result %+v", res)
	}
	if res.Usage.InputTokens != 30 || res.Usage.OutputTokens != 15 {
		t.Errorf("usage %+v, want the sum of three turns", res.Usage)
	}
	if res.Runs[0].Result.ExitCode != 1 || res.Runs[1].Result.Stdout != "42\n" {
		t.Errorf("runs %+v", res.Runs)
	}

	// The second request carries the model's own turn and the failure.
	second := model.Requests()[1].Messages
	if len(second) != 3 || second[1].Role != llm.Assistant || second[1].Blocks[0].ID != "t1" {
		t.Fatalf("second request messages %+v", second)
	}
	result := second[2].Blocks[0]
	if result.Kind != llm.ToolResult || result.ID != "t1" || !result.IsError || !strings.Contains(result.Text, "NameError") {
		t.Errorf("the failure did not go back to the model: %+v", result)
	}
	if !strings.Contains(model.Requests()[0].System, "at most 3 runs") {
		t.Error("the system prompt does not state the bound")
	}
}

func TestRunsAreBounded(t *testing.T) {
	model := llmtest.NewScript(
		llmtest.Calls("t1", "run_code", `{"language":"python","code":"boom"}`),
		llmtest.Calls("t2", "run_code", `{"language":"python","code":"boom"}`),
		llmtest.Calls("t3", "run_code", `{"language":"python","code":"boom"}`),
	)
	var runs atomic.Int32
	res, err := newAgent(t, model, fakeRunner(&runs), 2).Solve(context.Background(), "loop forever")
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != OutOfRuns || runs.Load() != 2 || len(res.Runs) != 2 || len(model.Requests()) != 3 {
		t.Fatalf("outcome %s, sandbox runs %d, model calls %d", res.Outcome, runs.Load(), len(model.Requests()))
	}
}

// Input the model got wrong is its to fix, and counts toward the bound.
func TestBadToolInputGoesBackToTheModel(t *testing.T) {
	model := llmtest.NewScript(
		llmtest.Calls("t1", "shell", `{"cmd":"ls"}`),
		llmtest.Calls("t2", "run_code", `{"language":"cobol","code":"x"}`),
		llmtest.Calls("t3", "run_code", `not json`),
		llmtest.Says("I give up."),
	)
	var runs atomic.Int32
	res, err := newAgent(t, model, fakeRunner(&runs), 5).Solve(context.Background(), "do it")
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != Answered || len(res.Runs) != 3 {
		t.Fatalf("result %+v", res)
	}
	for i, want := range []string{"unknown tool", "bad sandbox request", "not valid JSON"} {
		if !strings.Contains(res.Runs[i].Error, want) {
			t.Errorf("run %d error %q, want %q", i, res.Runs[i].Error, want)
		}
	}
	last := model.Requests()[3].Messages
	if !last[len(last)-1].Blocks[0].IsError {
		t.Error("the bad input was not reported to the model as an error")
	}
}

func TestRefusal(t *testing.T) {
	model := llmtest.NewScript(llmtest.Reply{Response: llm.Response{Stop: llm.Refusal}})
	var runs atomic.Int32
	res, err := newAgent(t, model, fakeRunner(&runs), 3).Solve(context.Background(), "something")
	if err != nil || res.Outcome != Refused || runs.Load() != 0 {
		t.Fatalf("res %+v err %v runs %d", res, err, runs.Load())
	}
}

func TestFailuresThatStopTheLoop(t *testing.T) {
	t.Run("model unavailable", func(t *testing.T) {
		model := llmtest.NewScript(llmtest.Reply{Err: llm.ErrUnavailable})
		var runs atomic.Int32
		_, err := newAgent(t, model, fakeRunner(&runs), 3).Solve(context.Background(), "x")
		if !errors.Is(err, llm.ErrUnavailable) {
			t.Fatalf("err %v", err)
		}
	})
	t.Run("sandbox broken", func(t *testing.T) {
		model := llmtest.NewScript(llmtest.Calls("t1", "run_code", `{"language":"python","code":"print(1)"}`))
		broken := errors.New("docker: daemon not running")
		runner := sandbox.RunnerFunc(func(context.Context, sandbox.Request) (sandbox.Result, error) {
			return sandbox.Result{}, broken
		})
		_, err := newAgent(t, model, runner, 3).Solve(context.Background(), "x")
		if !errors.Is(err, broken) {
			t.Fatalf("err %v", err)
		}
	})
	t.Run("empty task", func(t *testing.T) {
		var runs atomic.Int32
		_, err := newAgent(t, llmtest.NewScript(), fakeRunner(&runs), 3).Solve(context.Background(), "  ")
		if !errors.Is(err, ErrBadTask) {
			t.Fatalf("err %v", err)
		}
	})
}

// Two calls in one turn: both run, and both results go back in a single
// user message, matched by id.
func TestParallelCallsAnsweredTogether(t *testing.T) {
	two := llmtest.Reply{Response: llm.Response{Stop: llm.StopTool, Blocks: []llm.Block{
		{Kind: llm.ToolUse, ID: "a", Name: "run_code", Input: []byte(`{"language":"python","code":"print(1)"}`)},
		{Kind: llm.ToolUse, ID: "b", Name: "run_code", Input: []byte(`{"language":"node","code":"boom"}`)},
	}}}
	model := llmtest.NewScript(two, llmtest.Says("done"))
	var runs atomic.Int32
	res, err := newAgent(t, model, fakeRunner(&runs), 3).Solve(context.Background(), "two at once")
	if err != nil || res.Outcome != Answered || runs.Load() != 2 {
		t.Fatalf("res %+v err %v runs %d", res, err, runs.Load())
	}
	msgs := model.Requests()[1].Messages
	if len(msgs) != 3 {
		t.Fatalf("want task, model turn, one results message; got %d messages", len(msgs))
	}
	results := msgs[2].Blocks
	if msgs[2].Role != llm.User || len(results) != 2 || results[0].ID != "a" || results[1].ID != "b" ||
		results[0].IsError || !results[1].IsError {
		t.Fatalf("results %+v", results)
	}
}

// The limit can run out in the middle of a turn's calls.
func TestLimitReachedMidTurn(t *testing.T) {
	two := llmtest.Reply{Response: llm.Response{Stop: llm.StopTool, Blocks: []llm.Block{
		{Kind: llm.ToolUse, ID: "a", Name: "run_code", Input: []byte(`{"language":"python","code":"print(1)"}`)},
		{Kind: llm.ToolUse, ID: "b", Name: "run_code", Input: []byte(`{"language":"python","code":"print(2)"}`)},
	}}}
	var runs atomic.Int32
	res, err := newAgent(t, llmtest.NewScript(two), fakeRunner(&runs), 1).Solve(context.Background(), "x")
	if err != nil || res.Outcome != OutOfRuns || runs.Load() != 1 {
		t.Fatalf("res %+v err %v runs %d", res, err, runs.Load())
	}
}

func TestCutAnswers(t *testing.T) {
	for name, reply := range map[string]llmtest.Reply{
		"max tokens":        {Response: llm.Response{Stop: llm.MaxTokens, Blocks: []llm.Block{{Kind: llm.Text, Text: "half"}}}},
		"tool stop no call": {Response: llm.Response{Stop: llm.StopTool}},
		"empty end turn":    {Response: llm.Response{Stop: llm.EndTurn, Blocks: []llm.Block{{Kind: llm.Other}}}},
	} {
		t.Run(name, func(t *testing.T) {
			var runs atomic.Int32
			res, err := newAgent(t, llmtest.NewScript(reply), fakeRunner(&runs), 3).Solve(context.Background(), "x")
			if err != nil || res.Outcome != Cut {
				t.Fatalf("res %+v err %v", res, err)
			}
		})
	}
}

func TestCancelledSolve(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var runs atomic.Int32
	_, err := newAgent(t, llmtest.NewScript(llmtest.Says("x")), fakeRunner(&runs), 3).Solve(ctx, "x")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v", err)
	}
}
