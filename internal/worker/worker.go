// Package worker takes task ids off the queue and runs them.
//
// It knows two small interfaces, Queue and Runner, and nothing of HTTP,
// MCP or the store. On AWS the same loop body runs inside a Lambda
// that SQS invokes; locally Serve runs it in goroutines.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/zima-oss/agentrelay/internal/queue"
	"github.com/zima-oss/agentrelay/internal/task"
)

// Runner runs one task to its end; relay.Relay implements it. Run on a
// finished task must return it without doing anything: the queue delivers
// at least once.
type Runner interface {
	Run(ctx context.Context, taskID string) (*task.Task, error)
}

// Options configure Serve. Queue and Runner are required.
type Options struct {
	Queue  queue.Queue
	Runner Runner
	// Concurrency is how many tasks run at once; default 4.
	Concurrency int
	// MaxAttempts is how often a failing run is retried before its message
	// is dropped; default 3. A dropped task stays open in the store and is
	// queued again by the next start (relay.ResumeOpen).
	MaxAttempts int
	// ClaimBackoff is the pause after a failed Claim; default 1s.
	ClaimBackoff time.Duration
	Logger       *slog.Logger
}

// Serve claims and runs tasks until ctx ends or the queue closes, then
// waits for the runs in progress and returns. Cancelling ctx stops new
// claims only: a run in progress goes on (relay.Run does not listen to this
// ctx); relay.Shutdown is what interrupts runs.
func Serve(ctx context.Context, opts Options) error {
	if opts.Queue == nil || opts.Runner == nil {
		return errors.New("worker: Queue and Runner are required")
	}
	if opts.Concurrency <= 0 {
		opts.Concurrency = 4
	}
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 3
	}
	if opts.ClaimBackoff <= 0 {
		opts.ClaimBackoff = time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	var loops sync.WaitGroup
	for range opts.Concurrency {
		loops.Go(func() { loop(ctx, opts) })
	}
	loops.Wait()
	return nil
}

// loop is one worker: claim, run, acknowledge, repeat.
func loop(ctx context.Context, opts Options) {
	for {
		msg, err := opts.Queue.Claim(ctx)
		switch {
		case err == nil:
			handle(ctx, opts, msg)
		case ctx.Err() != nil, errors.Is(err, queue.ErrClosed):
			return
		default:
			// A queue that is down (SQS unreachable): wait and try again,
			// instead of spinning.
			opts.Logger.ErrorContext(ctx, "claim failed", "err", err)
			select {
			case <-time.After(opts.ClaimBackoff):
			case <-ctx.Done():
				return
			}
		}
	}
}

// handle runs one message and tells the queue how it went.
func handle(ctx context.Context, opts Options, msg queue.Message) {
	log := opts.Logger.With("task_id", msg.TaskID, "attempt", msg.Attempt)
	// The acknowledgement must reach the queue even when ctx has just
	// ended: WithoutCancel keeps ctx's values and drops its cancellation.
	ackCtx := context.WithoutCancel(ctx)

	tsk, err := opts.Runner.Run(ctx, msg.TaskID)
	var ackErr error
	switch {
	case err == nil:
		log.DebugContext(ctx, "task done", "status", tsk.Status)
		ackErr = opts.Queue.Done(ackCtx, msg)
	case ctx.Err() != nil:
		// We are stopping and the run was interrupted (relay.Shutdown).
		// Neither Done nor Retry: the task stays open, and the next start
		// queues it again (SQS would also redeliver the message).
		log.InfoContext(ctx, "task left open for the next start", "err", err)
		return
	case msg.Attempt >= opts.MaxAttempts:
		log.ErrorContext(ctx, "task run failed; giving up until the next start", "err", err)
		ackErr = opts.Queue.Done(ackCtx, msg)
	default:
		log.WarnContext(ctx, "task run failed; retrying", "err", err)
		ackErr = opts.Queue.Retry(ackCtx, msg)
	}
	if ackErr != nil {
		log.ErrorContext(ctx, "queue acknowledgement failed", "err", fmt.Errorf("message %s: %w", msg.ID, ackErr))
	}
}
