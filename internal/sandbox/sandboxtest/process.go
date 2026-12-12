// Package sandboxtest holds what tests need to check sandbox adapters: the
// contract every Runner must keep, and Process, a runner without isolation.
//
// Process runs the code as a plain child process on this machine. It is
// for tests only (it isolates nothing) and nothing outside _test.go files
// may use it.
package sandboxtest

import (
	"context"
	"fmt"
	"os/exec"

	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// Process runs code with the interpreters installed on this machine.
type Process struct{}

// interpreter is the program and arguments that read code from stdin.
func interpreter(l sandbox.Language) []string {
	switch l {
	case sandbox.Python:
		return []string{"python3", "-I", "-"} // -I: ignore PYTHON* variables and the user's site-packages
	case sandbox.Node:
		return []string{"node", "-"}
	}
	return nil
}

// Available reports whether this machine has the interpreter for l.
func (Process) Available(l sandbox.Language) bool {
	argv := interpreter(l)
	if argv == nil {
		return false
	}
	_, err := exec.LookPath(argv[0])
	return err == nil
}

// Run implements sandbox.Runner.
func (Process) Run(ctx context.Context, req sandbox.Request) (sandbox.Result, error) {
	req, err := sandbox.Check(req)
	if err != nil {
		return sandbox.Result{}, err
	}
	argv := interpreter(req.Language)
	path, err := exec.LookPath(argv[0])
	if err != nil {
		return sandbox.Result{}, fmt.Errorf("process runner: %w", err)
	}
	return sandbox.Exec(ctx, req, sandbox.Command{Path: path, Args: argv[1:]})
}
