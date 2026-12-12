package tools

import (
	"context"
	"fmt"
	"time"

	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// RunCodeName is the relay tool that runs a snippet in the sandbox.
const RunCodeName = "run_code"

// RunCodeArgs are the arguments of run_code.
type RunCodeArgs struct {
	Language string `json:"language"`
	Code     string `json:"code"`
	// TimeoutS is in whole seconds, 0 for the sandbox default.
	TimeoutS int `json:"timeout_s,omitempty"`
}

// RunCode is the relay tool backed by a sandbox runner. Its output is a
// sandbox.Result. A non-zero exit or a timeout is a successful call (the
// code ran; the result says how it ended); only a bad request or a broken
// sandbox is an error.
//
// At-least-once, like every tool: a run cut short by a shutdown runs again
// on resume, so the code should not rely on running exactly once.
func RunCode(runner sandbox.Runner) Tool {
	return Tool{
		Name: RunCodeName,
		Description: fmt.Sprintf("Runs code in an isolated sandbox: no network, read-only file system except /tmp, "+
			"limited memory and CPU. Languages: %v. Returns stdout, stderr and the exit code.", sandbox.Languages),
		Args: fmt.Sprintf(`{"language": "python"|"node", "code": string, "timeout_s"?: int (1..%d, default %d)}`,
			int(sandbox.MaxTimeout.Seconds()), int(sandbox.DefaultTimeout.Seconds())),
		Run: typed(func(ctx context.Context, input RunCodeArgs) (any, error) {
			return runner.Run(ctx, sandbox.Request{
				Language: sandbox.Language(input.Language),
				Code:     input.Code,
				Timeout:  time.Duration(input.TimeoutS) * time.Second,
			})
		}),
	}
}
