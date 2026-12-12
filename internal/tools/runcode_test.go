package tools

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/zima-oss/agentrelay/internal/sandbox"
)

func TestRunCodePassesTheRequestAndReturnsTheResult(t *testing.T) {
	var got sandbox.Request
	fake := sandbox.RunnerFunc(func(_ context.Context, req sandbox.Request) (sandbox.Result, error) {
		got = req
		return sandbox.Result{Stdout: "4\n", ExitCode: 0}, nil
	})
	reg, err := NewRegistry(RunCode(fake))
	if err != nil {
		t.Fatal(err)
	}
	out, err := reg.Call(context.Background(), RunCodeName, json.RawMessage(`{"language":"python","code":"print(2+2)","timeout_s":3}`))
	if err != nil {
		t.Fatal(err)
	}
	want := sandbox.Request{Language: sandbox.Python, Code: "print(2+2)", Timeout: 3 * time.Second}
	if got != want {
		t.Errorf("runner got %+v, want %+v", got, want)
	}
	if string(out) != `{"stdout":"4\n","stderr":"","exit_code":0}` {
		t.Errorf("output = %s", out)
	}
}

func TestRunCodeErrors(t *testing.T) {
	broken := errors.New("daemon down")
	fake := sandbox.RunnerFunc(func(context.Context, sandbox.Request) (sandbox.Result, error) {
		return sandbox.Result{}, broken
	})
	reg, err := NewRegistry(RunCode(fake))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Call(context.Background(), RunCodeName, json.RawMessage(`{"language":"python","code":"x"}`)); !errors.Is(err, broken) {
		t.Errorf("err = %v, want the runner's error", err)
	}
	if _, err := reg.Call(context.Background(), RunCodeName, json.RawMessage(`{"lang":"python"}`)); err == nil {
		t.Error("an unknown field must be an error")
	}
}
