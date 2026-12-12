package tools

import (
	"context"
	"time"

	"github.com/zima-oss/agentrelay/internal/agent"
)

// SolveName is the relay tool that runs the agent loop on a task.
const SolveName = "solve"

// SolveTimeout bounds one solve: a few model turns of up to a minute or
// so each, and the sandbox runs between them.
const SolveTimeout = 5 * time.Minute

// SolveArgs are the arguments of solve.
type SolveArgs struct {
	Task string `json:"task"`
}

// Solve is the relay tool backed by the agent loop. Its output is an
// agent.Result. A task the model could not solve is a successful call with
// that outcome; a model or sandbox failure is an error.
//
// At-least-once, like every tool: a solve cut short by a shutdown runs
// again from the start on resume, and pays for its model calls again.
func Solve(solve func(context.Context, string) (agent.Result, error)) Tool {
	return Tool{
		Name: SolveName,
		Description: "Solves a task by having a language model write a program, run it in the sandbox, " +
			"and fix it on failure, for a few runs at most. Returns the answer and every run.",
		Args:    `{"task": string}`,
		Timeout: SolveTimeout,
		Run: typed(func(ctx context.Context, input SolveArgs) (any, error) {
			return solve(ctx, input.Task)
		}),
	}
}
