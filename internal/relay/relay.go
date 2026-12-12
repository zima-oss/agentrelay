// Package relay is the application service: it takes task requests, runs
// their tool calls in parallel, and records every step in the event store.
// HTTP and MCP are thin adapters over this package.
package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/task"
	"github.com/zima-oss/agentrelay/internal/tools"
)

// Errors the adapters map to status codes.
var (
	ErrNotFound            = errors.New("task not found")
	ErrIdempotencyMismatch = errors.New("idempotency key was already used with a different request")
	ErrShuttingDown        = errors.New("relay is shutting down")
)

// storeWriteTimeout bounds one event-store write. Writes use their own
// context (see recorder), so they still happen after a tool timed out.
const storeWriteTimeout = 5 * time.Second

// Options configure a Relay. Store and Tools are required.
type Options struct {
	Store       eventstore.Store
	Tools       *tools.Registry
	MaxParallel int           // tool calls of one task at once; default 4
	TaskTimeout time.Duration // one run of one task; default 30s
	Logger      *slog.Logger
	Now         func() time.Time // injectable clock for tests
	NewID       func() string    // id for tasks without an idempotency key
}

// Relay runs tasks. It is safe for concurrent use.
type Relay struct {
	store       eventstore.Store
	tools       *tools.Registry
	maxParallel int
	taskTimeout time.Duration
	log         *slog.Logger
	now         func() time.Time
	newID       func() string

	// runs makes concurrent Run calls for the same task share one execution
	// instead of racing each other on the same stream.
	runs singleflight.Group
	// inflight counts running executions, so shutdown can wait for them.
	inflight sync.WaitGroup

	// base is cancelled by Shutdown; every run listens to it.
	base     context.Context
	stopRuns context.CancelFunc
	mu       sync.Mutex // guards closing
	closing  bool
}

// New builds a Relay with defaults for unset options.
func New(opts Options) (*Relay, error) {
	if opts.Store == nil || opts.Tools == nil {
		return nil, errors.New("relay: Store and Tools are required")
	}
	rly := &Relay{
		store: opts.Store, tools: opts.Tools,
		maxParallel: opts.MaxParallel, taskTimeout: opts.TaskTimeout,
		log: opts.Logger, now: opts.Now, newID: opts.NewID,
	}
	if rly.maxParallel <= 0 {
		rly.maxParallel = 4
	}
	if rly.taskTimeout <= 0 {
		rly.taskTimeout = 30 * time.Second
	}
	if rly.log == nil {
		rly.log = slog.New(slog.DiscardHandler)
	}
	if rly.now == nil {
		rly.now = time.Now
	}
	if rly.newID == nil {
		rly.newID = task.NewID
	}
	rly.base, rly.stopRuns = context.WithCancel(context.Background())
	return rly, nil
}

// Tools returns the registry, for adapters that list tools.
func (r *Relay) Tools() *tools.Registry { return r.tools }

// SubmitRequest asks for a new task.
type SubmitRequest struct {
	// IdempotencyKey makes retries safe: the same key returns the same task
	// instead of running the calls again. Optional.
	IdempotencyKey string
	Calls          []task.Call
}

// Submit creates a task (or finds the one created earlier with the same
// idempotency key), runs it to the end, and returns its final state.
// created is false when the task already existed.
//
// Submit runs the task inline. With a queue it would only record
// TaskCreated and put a message on the queue; a worker would call Run.
func (r *Relay) Submit(ctx context.Context, req SubmitRequest) (tsk *task.Task, created bool, err error) {
	if r.base.Err() != nil {
		return nil, false, ErrShuttingDown
	}
	id := r.newID()
	if req.IdempotencyKey != "" {
		id = task.IDForKey(req.IdempotencyKey)
	}
	createdEvent, err := task.NewTask(id, req.IdempotencyKey, req.Calls, r.now())
	if err != nil {
		return nil, false, err
	}
	for index, call := range createdEvent.Calls {
		if !r.tools.Has(call.Tool) {
			return nil, false, fmt.Errorf("%w: call %d: %w %q", task.ErrInvalidRequest, index, tools.ErrUnknownTool, call.Tool)
		}
	}

	_, err = r.append(ctx, id, 0, createdEvent)
	switch {
	case err == nil:
		created = true
		r.log.InfoContext(ctx, "task created", "task_id", id, "calls", len(createdEvent.Calls))
	case errors.Is(err, eventstore.ErrConflict) && req.IdempotencyKey != "":
		// The stream exists: this key was used before. Safe to return the
		// earlier task only if the request is the same.
		existing, err := r.Get(ctx, id)
		if err != nil {
			return nil, false, err
		}
		if existing.RequestHash != createdEvent.RequestHash {
			return nil, false, fmt.Errorf("%w (task %s)", ErrIdempotencyMismatch, id)
		}
		r.log.InfoContext(ctx, "idempotent replay", "task_id", id, "status", existing.Status)
	default:
		return nil, false, fmt.Errorf("create task: %w", err)
	}

	// Run also covers the replay case: if the earlier attempt crashed half
	// way, this finishes the calls that have no result yet.
	tsk, err = r.Run(ctx, id)
	return tsk, created, err
}

// Get rebuilds a task from its events.
func (r *Relay) Get(ctx context.Context, id string) (*task.Task, error) {
	recs, err := r.store.Load(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("load task %s: %w", id, err)
	}
	if len(recs) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	events := make([]task.Event, len(recs))
	for i, rec := range recs {
		if events[i], err = task.Decode(rec.Type, rec.Data); err != nil {
			return nil, fmt.Errorf("task %s event %d: %w", id, rec.Version, err)
		}
	}
	return task.Replay(events)
}

// Events returns the raw history of a task.
func (r *Relay) Events(ctx context.Context, id string) ([]eventstore.Record, error) {
	recs, err := r.store.Load(ctx, id)
	if err != nil {
		return nil, err
	}
	if len(recs) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return recs, nil
}

// Run executes the unfinished calls of a task and records the outcome.
// Calling it on a finished task just returns the task. Concurrent calls for
// the same id share one execution (singleflight).
func (r *Relay) Run(ctx context.Context, id string) (*task.Task, error) {
	if !r.begin() {
		return nil, fmt.Errorf("%w: task %s not started", ErrShuttingDown, id)
	}
	defer r.inflight.Done()
	shared, err, _ := r.runs.Do(id, func() (any, error) { return r.run(ctx, id) })
	if err != nil {
		return nil, err
	}
	// Each caller gets its own copy: they may be in different goroutines.
	return shared.(*task.Task).Clone(), nil
}

// begin registers a run with the WaitGroup, unless shutdown has started.
// Add and the closing check happen under one mutex, so Shutdown cannot
// start waiting between them (WaitGroup forbids Add from 0 during Wait).
func (r *Relay) begin() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing {
		return false
	}
	r.inflight.Add(1)
	return true
}

func (r *Relay) run(parent context.Context, id string) (*task.Task, error) {
	// The run must not die with the caller's request: if an HTTP client
	// disconnects, r.Context() is cancelled, and the task would stop half
	// way. WithoutCancel keeps the values (trace ids, loggers) but drops
	// the cancellation; WithTimeout puts our own limit back.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), r.taskTimeout)
	defer cancel()
	// ...and the relay's own shutdown signal back: AfterFunc calls cancel
	// when r.base is cancelled. stop() unregisters it when run returns.
	stop := context.AfterFunc(r.base, cancel)
	defer stop()

	tsk, err := r.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if tsk.Status.Terminal() {
		return tsk, nil
	}

	rec := &recorder{relay: r, ctx: ctx, task: tsk}
	pending := tsk.PendingCalls()
	r.log.InfoContext(ctx, "task run", "task_id", id, "pending_calls", len(pending), "version", tsk.Version)

	// errgroup: run goroutines, wait for all, keep the first error.
	// WithContext cancels groupCtx as soon as one goroutine returns an error;
	// SetLimit caps how many run at once (group.Go blocks when the limit is hit).
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(r.maxParallel)
	for _, callIndex := range pending {
		call := tsk.Calls[callIndex].Call
		group.Go(func() error {
			// Go 1.22+: callIndex and call are new variables in each iteration,
			// so the closure captures this iteration's values.
			if err := groupCtx.Err(); err != nil {
				return err // the run is already stopping; do not start
			}
			if err := rec.record(task.ToolCallStarted{Index: callIndex, At: r.now().UTC()}); err != nil {
				return err
			}
			start := time.Now()
			out, toolErr := r.tools.Call(groupCtx, call.Tool, call.Args)
			if toolErr != nil && interrupted(ctx, groupCtx) {
				// Stopped from outside (shutdown, or a sibling's store
				// failure), not by the tool and not by the task deadline.
				// Recording a failure would blame the tool forever; leave
				// the call open instead, and the next run retries it.
				return fmt.Errorf("call %d interrupted: %w", callIndex, context.Cause(groupCtx))
			}
			fin := task.ToolCallFinished{Index: callIndex, DurationMS: time.Since(start).Milliseconds(), At: r.now().UTC()}
			if toolErr != nil {
				// A tool error is a result, not a reason to stop the other
				// calls, so it is recorded and not returned to errgroup.
				fin.Error = toolErr.Error()
			} else {
				fin.Output = out
			}
			return rec.record(fin)
		})
	}
	werr := group.Wait()
	timedOut := errors.Is(ctx.Err(), context.DeadlineExceeded)

	if werr != nil && !timedOut {
		// Shutdown or a store failure. The task stays open: calls without
		// ToolCallFinished are retried by the next Run of this task.
		if r.base.Err() != nil {
			r.log.WarnContext(ctx, "task run interrupted by shutdown", "task_id", id)
			return nil, fmt.Errorf("%w: task %s left open for resume", ErrShuttingDown, id)
		}
		r.log.ErrorContext(ctx, "task run aborted", "task_id", id, "err", werr)
		return nil, fmt.Errorf("run task %s: %w", id, werr)
	}

	// Every call has a result, or the deadline cut the run short.
	var closing task.Event
	if rec.task.AllCallsFinished() {
		closing = rec.task.Outcome(r.now())
	}
	if _, ok := closing.(task.TaskCompleted); !ok && timedOut {
		// Same reason whether the deadline stopped a running call or kept
		// one from starting, so the answer does not depend on MaxParallel.
		closing = task.TaskFailed{Reason: fmt.Sprintf("task timed out after %s", r.taskTimeout), At: r.now().UTC()}
	}
	if err := rec.record(closing); err != nil {
		return nil, fmt.Errorf("finish task %s: %w", id, errors.Join(werr, err))
	}
	r.log.InfoContext(ctx, "task finished", "task_id", id, "status", rec.task.Status, "version", rec.task.Version)
	return rec.task, nil
}

// interrupted reports whether the group was cancelled for a reason other
// than the task's own deadline.
func interrupted(runCtx, groupCtx context.Context) bool {
	return groupCtx.Err() != nil && !errors.Is(runCtx.Err(), context.DeadlineExceeded)
}

// Shutdown stops the relay: no new runs start, running ones are interrupted
// (their unfinished calls stay open and resume on the next start), and it
// waits for them to return or for ctx to end. Call it after the HTTP server
// has stopped, so requests that could finish in the grace period did.
func (r *Relay) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	r.closing = true
	r.mu.Unlock()
	r.stopRuns()

	// WaitGroup.Wait has no timeout. Wait in a goroutine and select on
	// its "done" channel and ctx: the standard way to bound it.
	done := make(chan struct{})
	go func() {
		r.inflight.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// append encodes one event and writes it at expected version.
func (r *Relay) append(ctx context.Context, stream string, expected int64, e task.Event) (int64, error) {
	typ, data, err := task.Encode(e)
	if err != nil {
		return 0, err
	}
	return r.store.Append(ctx, stream, expected, eventstore.Event{Type: typ, Data: data})
}

// recorder serializes writes of one task run. Many goroutines call record;
// the mutex makes them take turns, so each append sees the version the
// previous one produced. The local Task is kept up to date the same way,
// which also checks every event against the domain rules before it is
// stored.
type recorder struct {
	relay *Relay
	ctx   context.Context // the run's context, for its values only
	mu    sync.Mutex
	task  *task.Task
}

func (rc *recorder) record(event task.Event) error {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	next := rc.task.Clone()
	if err := next.Apply(event); err != nil {
		return err // a bug in the runner, not in the store
	}
	// Store writes get their own short deadline and ignore the task's
	// cancellation: a tool that hit the task timeout must still get its
	// ToolCallFinished written. WithoutCancel keeps the run's values
	// (trace ids later), which context.Background() would drop.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(rc.ctx), storeWriteTimeout)
	defer cancel()
	if _, err := rc.relay.append(ctx, rc.task.ID, rc.task.Version, event); err != nil {
		// ErrConflict here means another process wrote to this task.
		// With one process that would be a bug; with SQS workers it is
		// the signal "someone else owns this task".
		return err
	}
	rc.task = next
	return nil
}
