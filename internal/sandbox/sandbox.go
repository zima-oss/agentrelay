// Package sandbox is the port for running untrusted code: a Runner takes a
// snippet in one language and returns what it printed and how it exited.
//
// Adapters live in sub-packages: docker (the real one: no network,
// read-only root file system, limits) and, for tests only, the process
// runner in sandboxtest, and ecs (Fargate RunTask, one task per run) behind
// the same interface.
package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"
)

// Language is a language a Runner can run.
type Language string

// The supported languages, one pinned image each.
const (
	Python Language = "python"
	Node   Language = "node"
)

// Languages lists every supported language, in a stable order.
var Languages = []Language{Python, Node}

// Limits that hold for every adapter.
const (
	MaxCodeBytes   = 64 << 10         // 64 KiB of source
	MaxOutputBytes = 64 << 10         // per stream; the rest is dropped and Truncated set
	DefaultTimeout = 10 * time.Second // when the request names none
	MaxTimeout     = 20 * time.Second // below the relay's default task timeout (30s)
)

// ErrBadRequest marks a request no adapter would run: unknown language,
// empty or oversized code, a timeout out of range.
var ErrBadRequest = errors.New("bad sandbox request")

// Request is one snippet to run.
type Request struct {
	Language Language
	Code     string
	Timeout  time.Duration // 0 means DefaultTimeout
}

// Result is what the code did. A non-zero exit code or a timeout is a
// Result, not an error: the code ran and this is its outcome.
type Result struct {
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	ExitCode  int    `json:"exit_code"`           // -1 when timed out
	TimedOut  bool   `json:"timed_out,omitempty"` // killed at the request's timeout
	Truncated bool   `json:"truncated,omitempty"` // stdout or stderr went over MaxOutputBytes
}

// Runner runs code in isolation. The contract (checked for every adapter by
// sandboxtest.Contract):
//   - a bad request returns an error wrapping ErrBadRequest and runs nothing;
//   - the code's own failure (exit code, timeout, too much output) is a Result;
//   - when ctx ends before the code does, Run stops it and returns an error
//     wrapping ctx's error, so the caller can tell "interrupted" from "failed";
//   - anything else (the adapter itself is broken) is an error.
type Runner interface {
	Run(ctx context.Context, req Request) (Result, error)
}

// RunnerFunc lets a plain function be a Runner (fakes in tests).
type RunnerFunc func(ctx context.Context, req Request) (Result, error)

// Run calls f.
func (f RunnerFunc) Run(ctx context.Context, req Request) (Result, error) { return f(ctx, req) }

// Check validates req and fills in the default timeout.
func Check(req Request) (Request, error) {
	switch {
	case !isLanguage(req.Language):
		return req, fmt.Errorf("%w: unknown language %q (have %s)", ErrBadRequest, req.Language, languageList())
	case strings.TrimSpace(req.Code) == "":
		return req, fmt.Errorf("%w: code is empty", ErrBadRequest)
	case len(req.Code) > MaxCodeBytes:
		return req, fmt.Errorf("%w: code is %d bytes, max %d", ErrBadRequest, len(req.Code), MaxCodeBytes)
	case req.Timeout < 0 || req.Timeout > MaxTimeout:
		return req, fmt.Errorf("%w: timeout %s is outside 0..%s", ErrBadRequest, req.Timeout, MaxTimeout)
	}
	if req.Timeout == 0 {
		req.Timeout = DefaultTimeout
	}
	return req, nil
}

func isLanguage(lang Language) bool {
	return slices.Contains(Languages, lang)
}

func languageList() string {
	names := make([]string, len(Languages))
	for i, l := range Languages {
		names[i] = string(l)
	}
	return strings.Join(names, ", ")
}

// Command is how an adapter starts one run: a program with arguments that
// reads the code from standard input. Stop, if set, is called when the run
// must end early (timeout or ctx), before the program itself is killed; the
// docker adapter uses it to remove the container, which killing the docker
// client alone would leave running.
type Command struct {
	Path string
	Args []string
	Stop func()
}

// stopWait bounds how long Exec waits for output pipes after a kill.
const stopWait = 5 * time.Second

// Exec runs one checked request with cmd: the code goes to stdin, stdout
// and stderr are captured up to MaxOutputBytes each, and the run is killed
// at req.Timeout. It is the shared core of the adapters, so each of them
// keeps the Runner contract the same way.
func Exec(ctx context.Context, req Request, cmd Command) (Result, error) {
	runCtx, cancel := context.WithTimeout(ctx, req.Timeout)
	defer cancel()

	proc := exec.CommandContext(runCtx, cmd.Path, cmd.Args...) // #nosec G204 -- the path and args come from the adapter, not the request
	proc.Stdin = strings.NewReader(req.Code)
	stdout, stderr := &capped{limit: MaxOutputBytes}, &capped{limit: MaxOutputBytes}
	proc.Stdout, proc.Stderr = stdout, stderr
	// By default CommandContext only kills the process. Cancel replaces
	// that, so the adapter can clean up first; WaitDelay stops Wait from
	// hanging on pipes a child process still holds open.
	proc.Cancel = func() error {
		if cmd.Stop != nil {
			cmd.Stop()
		}
		return proc.Process.Kill()
	}
	proc.WaitDelay = stopWait

	runErr := proc.Run()
	res := Result{Stdout: stdout.String(), Stderr: stderr.String(), Truncated: stdout.cut || stderr.cut}

	// Order matters: the caller's ctx first (interrupted, not the code's
	// fault), then our own deadline (the code ran too long).
	if err := ctx.Err(); err != nil {
		return Result{}, fmt.Errorf("sandbox run stopped: %w", err)
	}
	if runCtx.Err() != nil {
		res.TimedOut, res.ExitCode = true, -1
		return res, nil
	}
	var exitErr *exec.ExitError
	if errors.As(runErr, &exitErr) {
		res.ExitCode = exitErr.ExitCode()
		return res, nil
	}
	if runErr != nil {
		return Result{}, fmt.Errorf("sandbox: run %s: %w", cmd.Path, runErr)
	}
	return res, nil
}

// capped is an io.Writer that keeps the first limit bytes and drops the
// rest. It never returns an error: a writer that fails would make the
// program see a broken pipe, and the output it printed before is still
// worth returning.
type capped struct {
	limit int
	buf   strings.Builder
	cut   bool
}

func (c *capped) Write(chunk []byte) (int, error) {
	room := c.limit - c.buf.Len()
	if len(chunk) > room {
		c.cut = true
		c.buf.Write(chunk[:max(room, 0)])
		return len(chunk), nil
	}
	c.buf.Write(chunk)
	return len(chunk), nil
}

func (c *capped) String() string { return c.buf.String() }
