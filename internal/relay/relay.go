// Package relay is the application service: it takes task requests, runs
// their tool calls in parallel, and records every step in the event store.
// HTTP and MCP are thin adapters over this package.
//
// A task runs in the background: Submit records TaskCreated
// and puts the task id on a queue; a worker (internal/worker) claims it and
// calls Run. Wait lets a caller block until a task is done.
package relay

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/queue"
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

// defaultPollInterval is how often Wait re-reads a task.
const defaultPollInterval = 50 * time.Millisecond

// List pagination limits.
const (
	DefaultListLimit = 20
	MaxListLimit     = 100
)

// Options configure a Relay. Store, Queue and Tools are required.
type Options struct {
	Store       eventstore.Store
	Queue       queue.Queue
	Tools       *tools.Registry
	MaxParallel int           // tool calls of one task at once; default 4
	TaskTimeout time.Duration // one run of one task; default 30s
	Logger      *slog.Logger
	Now         func() time.Time // injectable clock for tests
	NewID       func() string    // id for tasks without an idempotency key
	// PollInterval is how often Wait re-reads a task; default 50ms.
	PollInterval time.Duration
	// Tracer makes the spans task.submit, task.run and one per tool call;
	// default a no-op tracer.
	Tracer trace.Tracer
}

// Relay runs tasks. It is safe for concurrent use.
type Relay struct {
	store       eventstore.Store
	queue       queue.Queue
	tools       *tools.Registry
	poll        time.Duration
	tracer      trace.Tracer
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
	if opts.Store == nil || opts.Queue == nil || opts.Tools == nil {
		return nil, errors.New("relay: Store, Queue and Tools are required")
	}
	rly := &Relay{
		store: opts.Store, queue: opts.Queue, tools: opts.Tools, poll: opts.PollInterval, tracer: opts.Tracer,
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
	if rly.tracer == nil {
		rly.tracer = noop.NewTracerProvider().Tracer("")
	}
	if rly.poll <= 0 {
		rly.poll = defaultPollInterval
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
// idempotency key), puts it on the queue, and returns at once: the task is
// pending, a worker runs it. created is false when the task already existed.
// An existing task that is not finished is queued again, so a retried
// Submit also restarts a task whose earlier message was lost.
func (r *Relay) Submit(ctx context.Context, req SubmitRequest) (tsk *task.Task, created bool, err error) {
	ctx, span := r.tracer.Start(ctx, "task.submit", trace.WithAttributes(attribute.Int("task.calls", len(req.Calls))))
	defer func() {
		span.SetAttributes(attribute.Bool("task.created", created))
		endSpan(span, err)
	}()
	if r.base.Err() != nil {
		return nil, false, ErrShuttingDown
	}
	id := r.newID()
	if req.IdempotencyKey != "" {
		id = task.IDForKey(req.IdempotencyKey)
	}
	span.SetAttributes(attribute.String("task.id", id))
	createdEvent, err := task.NewTask(id, req.IdempotencyKey, req.Calls, r.now())
	if err != nil {
		return nil, false, err
	}
	// The worker continues this trace from the stored context.
	createdEvent.TraceParent = traceParent(ctx)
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

	tsk, err = r.Get(ctx, id)
	if err != nil {
		return nil, false, err
	}
	if !tsk.Status.Terminal() {
		// The event is stored but the message is not sent yet. If Enqueue
		// fails here, the task is open with nobody running it: a retried
		// Submit or the next start (ResumeOpen) queues it again. Writing
		// both in one transaction (an "outbox") would close that gap; the
		// cheap repair is enough here.
		if err := r.queue.Enqueue(ctx, id); err != nil {
			return nil, false, fmt.Errorf("queue task %s: %w", id, err)
		}
	}
	return tsk, created, nil
}

// Wait returns the task once it is finished, or its latest state when ctx
// ends first (check Status.Terminal). It re-reads the store every
// PollInterval: polling works across processes (a Lambda worker),
// where an in-memory "done" signal would not.
func (r *Relay) Wait(ctx context.Context, id string) (*task.Task, error) {
	ticker := time.NewTicker(r.poll)
	defer ticker.Stop()
	for {
		// Reads use a context without ctx's cancellation, so the last
		// read after ctx ends still returns the latest state.
		tsk, err := r.Get(context.WithoutCancel(ctx), id)
		if err != nil || tsk.Status.Terminal() {
			return tsk, err
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return tsk, nil
		}
	}
}

// ResumeOpen queues every task that is not finished: the ones a crash or a
// shutdown left half way. Call it once at start-up, before the workers
// start. It returns how many tasks it queued.
func (r *Relay) ResumeOpen(ctx context.Context) (int, error) {
	ids, err := r.store.Streams(ctx)
	if err != nil {
		return 0, fmt.Errorf("list tasks: %w", err)
	}
	queued := 0
	for _, id := range ids {
		tsk, err := r.Get(ctx, id)
		if err != nil {
			return queued, err
		}
		if tsk.Status.Terminal() {
			continue
		}
		if err := r.queue.Enqueue(ctx, id); err != nil {
			return queued, fmt.Errorf("queue task %s: %w", id, err)
		}
		queued++
		r.log.InfoContext(ctx, "task resumed", "task_id", id, "status", tsk.Status)
	}
	return queued, nil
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

// ListRequest asks for a page of tasks, newest first.
type ListRequest struct {
	Limit  int         // 0 means DefaultListLimit; at most MaxListLimit
	Cursor string      // next_cursor from the previous page; empty starts at the newest
	Status task.Status // optional filter; empty means every status
}

// ListResult is one page of tasks, newest first.
type ListResult struct {
	Tasks      []*task.Task `json:"tasks"`
	NextCursor string       `json:"next_cursor,omitempty"`
}

type listCursor struct {
	At time.Time `json:"at"`
	ID string    `json:"id"`
}

// List returns the tasks, newest first, using the store's Streams to find them
// and Get to rebuild each state from its events. This reads the whole store:
// fine while the store is small; an index of task metadata would replace it
// when that gets slow, like Streams.
func (r *Relay) List(ctx context.Context, req ListRequest) (ListResult, error) {
	limit := req.Limit
	if limit == 0 {
		limit = DefaultListLimit
	}
	if limit < 0 || limit > MaxListLimit {
		return ListResult{}, fmt.Errorf("%w: limit must be 1..%d, got %d", task.ErrInvalidRequest, MaxListLimit, req.Limit)
	}
	if req.Status != "" && !validStatus(req.Status) {
		return ListResult{}, fmt.Errorf("%w: unknown status %q (want pending, running, completed or failed)", task.ErrInvalidRequest, req.Status)
	}
	var after *listCursor
	if req.Cursor != "" {
		cursor, err := decodeCursor(req.Cursor)
		if err != nil {
			return ListResult{}, fmt.Errorf("%w: invalid cursor: %w", task.ErrInvalidRequest, err)
		}
		after = &cursor
	}

	ids, err := r.store.Streams(ctx)
	if err != nil {
		return ListResult{}, fmt.Errorf("list tasks: %w", err)
	}
	tasks := make([]*task.Task, 0, len(ids))
	for _, id := range ids {
		tsk, err := r.Get(ctx, id)
		if err != nil {
			return ListResult{}, err
		}
		if req.Status != "" && tsk.Status != req.Status {
			continue
		}
		if after != nil && !olderThan(tsk, *after) {
			continue
		}
		tasks = append(tasks, tsk)
	}
	slices.SortFunc(tasks, func(first, second *task.Task) int {
		if !first.CreatedAt.Equal(second.CreatedAt) {
			if first.CreatedAt.After(second.CreatedAt) {
				return -1
			}
			return 1
		}
		// Newest first; equal creation times fall back to the id, descending,
		// so the order is stable across pages.
		if first.ID > second.ID {
			return -1
		}
		if first.ID < second.ID {
			return 1
		}
		return 0
	})

	result := ListResult{Tasks: tasks}
	if len(tasks) > limit {
		result.Tasks = tasks[:limit]
		last := result.Tasks[len(result.Tasks)-1]
		if result.NextCursor, err = encodeCursor(last); err != nil {
			return ListResult{}, err
		}
	}
	return result, nil
}

func validStatus(status task.Status) bool {
	switch status {
	case task.StatusPending, task.StatusRunning, task.StatusCompleted, task.StatusFailed:
		return true
	}
	return false
}

// olderThan reports whether tsk sorts after cursor: the next page starts
// strictly after the last task of the previous page.
func olderThan(tsk *task.Task, cursor listCursor) bool {
	if !tsk.CreatedAt.Equal(cursor.At) {
		return tsk.CreatedAt.Before(cursor.At)
	}
	return tsk.ID < cursor.ID
}

func encodeCursor(tsk *task.Task) (string, error) {
	data, err := json.Marshal(listCursor{At: tsk.CreatedAt, ID: tsk.ID})
	if err != nil {
		return "", fmt.Errorf("encode list cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func decodeCursor(raw string) (listCursor, error) {
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return listCursor{}, fmt.Errorf("decode base64: %w", err)
	}
	var cursor listCursor
	if err := json.Unmarshal(data, &cursor); err != nil {
		return listCursor{}, fmt.Errorf("decode JSON: %w", err)
	}
	if cursor.ID == "" || cursor.At.IsZero() {
		return listCursor{}, errors.New("cursor is missing its position")
	}
	return cursor, nil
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
	base, cancelBase := context.WithCancel(context.WithoutCancel(parent))
	defer cancelBase()
	// ...and the relay's own shutdown signal back: AfterFunc calls
	// cancelBase when r.base is cancelled. stop() unregisters it on return.
	stop := context.AfterFunc(r.base, cancelBase)
	defer stop()

	getCtx, cancelGet := context.WithTimeout(base, storeWriteTimeout)
	tsk, err := r.Get(getCtx, id)
	cancelGet()
	if err != nil {
		return nil, err
	}
	if tsk.Status.Terminal() {
		return tsk, nil
	}
	timeout := r.timeoutFor(tsk)
	ctx, cancel := context.WithTimeout(base, timeout)
	defer cancel()

	// A worker's ctx carries no trace: continue the one that submitted the
	// task, stored in TaskCreated. So the submit, the run and every tool
	// call form one trace, even across a restart.
	if !trace.SpanContextFromContext(ctx).IsValid() && tsk.TraceParent != "" {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": tsk.TraceParent})
	}
	ctx, span := r.tracer.Start(ctx, "task.run", trace.WithAttributes(
		attribute.String("task.id", id), attribute.Int64("task.version", tsk.Version)))
	var runErr error
	defer func() { endSpan(span, runErr) }()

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
			callCtx, callSpan := r.tracer.Start(groupCtx, "tool "+call.Tool, trace.WithAttributes(
				attribute.String("tool.name", call.Tool), attribute.Int("tool.call_index", callIndex)))
			out, toolErr := r.tools.Call(callCtx, call.Tool, call.Args)
			endSpan(callSpan, toolErr)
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
			runErr = fmt.Errorf("%w: task %s left open for resume", ErrShuttingDown, id)
			return nil, runErr
		}
		r.log.ErrorContext(ctx, "task run aborted", "task_id", id, "err", werr)
		runErr = fmt.Errorf("run task %s: %w", id, werr)
		return nil, runErr
	}

	// Every call has a result, or the deadline cut the run short.
	var closing task.Event
	if rec.task.AllCallsFinished() {
		closing = rec.task.Outcome(r.now())
	}
	if _, ok := closing.(task.TaskCompleted); !ok && timedOut {
		// Same reason whether the deadline stopped a running call or kept
		// one from starting, so the answer does not depend on MaxParallel.
		closing = task.TaskFailed{Reason: fmt.Sprintf("task timed out after %s", timeout), At: r.now().UTC()}
	}
	if err := rec.record(closing); err != nil {
		runErr = fmt.Errorf("finish task %s: %w", id, errors.Join(werr, err))
		return nil, runErr
	}
	r.log.InfoContext(ctx, "task finished", "task_id", id, "status", rec.task.Status, "version", rec.task.Version)
	span.SetAttributes(attribute.String("task.status", string(rec.task.Status)))
	return rec.task, nil
}

// timeoutFor is the task's deadline: TaskTimeout, or the largest timeout
// of a tool it calls when that is longer (an agent loop needs minutes).
func (r *Relay) timeoutFor(tsk *task.Task) time.Duration {
	timeout := r.taskTimeout
	for _, call := range tsk.Calls {
		timeout = max(timeout, r.tools.Timeout(call.Tool))
	}
	return timeout
}

// endSpan marks a span failed when err is set, then ends it. A failed tool
// call shows red in Jaeger with its error; the task's own span shows only
// failures of the service (store, shutdown), not of the tools.
func endSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// traceParent returns ctx's W3C traceparent, or "" when ctx has no
// recording span (tracing off).
func traceParent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier["traceparent"]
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
	_, err := rc.relay.append(ctx, rc.task.ID, rc.task.Version, event)
	if finished, ok := event.(task.ToolCallFinished); ok && errors.Is(err, eventstore.ErrTooLarge) {
		// The result does not fit the store. Record the call as failed
		// instead: a task that can never write its result would otherwise
		// run again on every retry and every start, paying each time.
		finished.Output, finished.Error = nil, fmt.Sprintf("result too large to store: %v", err)
		next = rc.task.Clone()
		if err := next.Apply(finished); err != nil {
			return err
		}
		_, err = rc.relay.append(ctx, rc.task.ID, rc.task.Version, finished)
	}
	if err != nil {
		// ErrConflict here means another process wrote to this task.
		// With one process that would be a bug; with SQS workers it is
		// the signal "someone else owns this task".
		return err
	}
	rc.task = next
	return nil
}
