package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/eventstore/file"
	"github.com/zima-oss/agentrelay/internal/eventstore/memory"
	"github.com/zima-oss/agentrelay/internal/queue"
	"github.com/zima-oss/agentrelay/internal/queue/inproc"
	"github.com/zima-oss/agentrelay/internal/task"
	"github.com/zima-oss/agentrelay/internal/tools"
)

// TestMain fails the package if any test leaves a goroutine running.
func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// probe is a test tool that counts calls and the peak number of calls
// running at the same time. With hold set, each call reports on started
// and then waits for a value on hold: the test decides when calls end.
type probe struct {
	calls, running, peak atomic.Int64
	delay                time.Duration
	started, hold        chan struct{}
}

func (p *probe) tool() tools.Tool {
	return tools.Tool{Name: "probe", Run: func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		p.calls.Add(1)
		now := p.running.Add(1)
		defer p.running.Add(-1)
		for { // lock-free "max": retry until our value is stored or beaten
			old := p.peak.Load()
			if now <= old || p.peak.CompareAndSwap(old, now) {
				break
			}
		}
		var done <-chan struct{}
		if p.hold != nil {
			p.started <- struct{}{}
			done = p.hold
		} else {
			timer := make(chan struct{})
			stop := time.AfterFunc(p.delay, func() { close(timer) })
			defer stop.Stop()
			done = timer
		}
		select {
		case <-done:
			return json.RawMessage(`{"ok":true}`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
}

func newRelay(t *testing.T, store eventstore.Store, o Options, extra ...tools.Tool) *Relay {
	t.Helper()
	reg, err := tools.NewRegistry(append(tools.Builtins(), extra...)...)
	if err != nil {
		t.Fatal(err)
	}
	o.Store, o.Tools = store, reg
	if o.Queue == nil {
		o.Queue = inproc.New()
	}
	r, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// submitAndRun is Submit followed by what a worker does: Run. These tests
// check the run itself, so they call it directly instead of starting a
// worker; internal/worker and cmd/agentrelay test the two together.
func submitAndRun(ctx context.Context, r *Relay, req SubmitRequest) (*task.Task, bool, error) {
	tsk, created, err := r.Submit(ctx, req)
	if err != nil {
		return nil, false, err
	}
	tsk, err = r.Run(ctx, tsk.ID)
	return tsk, created, err
}

func calls(spec ...string) []task.Call {
	out := make([]task.Call, 0, len(spec)/2)
	for i := 0; i < len(spec); i += 2 {
		out = append(out, task.Call{Tool: spec[i], Args: json.RawMessage(spec[i+1])})
	}
	return out
}

func advancingClock() func() time.Time {
	var tick atomic.Int64
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return func() time.Time { return base.Add(time.Duration(tick.Add(1)) * time.Second) }
}

func taskIDs(tasks []*task.Task) []string {
	ids := make([]string, len(tasks))
	for i, tsk := range tasks {
		ids[i] = tsk.ID
	}
	return ids
}

func TestSubmitRunsAllCalls(t *testing.T) {
	r := newRelay(t, memory.New(), Options{})
	got, created, err := submitAndRun(context.Background(), r, SubmitRequest{Calls: calls(
		"sha256", `{"text":"abc"}`,
		"text_stats", `{"text":"a b"}`,
		"sleep", `{"ms":1}`,
	)})
	if err != nil {
		t.Fatal(err)
	}
	if !created || got.Status != task.StatusCompleted {
		t.Fatalf("created=%v status=%s", created, got.Status)
	}
	// 1 created + 3 started + 3 finished + 1 completed
	if got.Version != 8 {
		t.Errorf("version = %d, want 8", got.Version)
	}
	if string(got.Calls[1].Output) != `{"chars":3,"bytes":3,"words":2,"lines":1}` {
		t.Errorf("text_stats output = %s", got.Calls[1].Output)
	}
}

func TestFailedCallFailsTaskButOthersFinish(t *testing.T) {
	r := newRelay(t, memory.New(), Options{})
	got, _, err := submitAndRun(context.Background(), r, SubmitRequest{Calls: calls(
		"fail", `{"message":"bad input"}`,
		"sha256", `{"text":"x"}`,
	)})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != task.StatusFailed || got.FailReason != "1 of 2 tool calls failed" {
		t.Fatalf("status=%s reason=%q", got.Status, got.FailReason)
	}
	if got.Calls[0].Error != "bad input" || got.Calls[1].Status != task.CallSucceeded {
		t.Errorf("calls = %+v", got.Calls)
	}
}

// TestParallelismIsBounded checks the limit without measuring time: every
// call blocks until the test lets it go, and the test lets one go only after
// another has started. With a working limit of 2, exactly 2 are ever in
// flight; with a broken one, the extra calls start while the first two are
// still held, and the peak shows it.
func TestParallelismIsBounded(t *testing.T) {
	const limit, total = 2, 6
	p := &probe{started: make(chan struct{}), hold: make(chan struct{})}
	r := newRelay(t, memory.New(), Options{MaxParallel: limit}, p.tool())

	result := make(chan *task.Task, 1)
	go func() {
		got, _, err := submitAndRun(context.Background(), r, SubmitRequest{Calls: calls(
			"probe", `{}`, "probe", `{}`, "probe", `{}`, "probe", `{}`, "probe", `{}`, "probe", `{}`,
		)})
		if err != nil {
			t.Error(err)
		}
		result <- got
	}()

	for range limit { // the first two start; both stay held
		<-p.started
	}
	for range total - limit { // free one, the next one starts in its place
		p.hold <- struct{}{}
		<-p.started
	}
	for range limit { // free the last two
		p.hold <- struct{}{}
	}
	if got := <-result; got == nil || got.Status != task.StatusCompleted {
		t.Fatalf("task = %+v", got)
	}
	if peak := p.peak.Load(); peak != limit {
		t.Errorf("peak concurrency = %d, want %d", peak, limit)
	}
}

func TestIdempotentSubmit(t *testing.T) {
	p := &probe{}
	r := newRelay(t, memory.New(), Options{}, p.tool())
	ctx := context.Background()
	req := SubmitRequest{IdempotencyKey: "order-42", Calls: calls("probe", `{}`, "sha256", `{"text":"a"}`)}

	first, created, err := submitAndRun(ctx, r, req)
	if err != nil || !created {
		t.Fatalf("first submit: created=%v err=%v", created, err)
	}
	// Same request, JSON formatted differently: still the same request.
	req.Calls[1].Args = json.RawMessage(`{ "text" : "a" }`)
	second, created, err := submitAndRun(ctx, r, req)
	if err != nil || created {
		t.Fatalf("second submit: created=%v err=%v", created, err)
	}
	if first.ID != second.ID || first.Version != second.Version {
		t.Errorf("first %s v%d, second %s v%d", first.ID, first.Version, second.ID, second.Version)
	}
	if n := p.calls.Load(); n != 1 {
		t.Errorf("probe ran %d times, want 1", n)
	}

	_, _, err = submitAndRun(ctx, r, SubmitRequest{IdempotencyKey: "order-42", Calls: calls("sha256", `{"text":"b"}`)})
	if !errors.Is(err, ErrIdempotencyMismatch) {
		t.Errorf("different body, same key: err = %v", err)
	}
}

func TestConcurrentDuplicateSubmitsRunOnce(t *testing.T) {
	p := &probe{delay: 20 * time.Millisecond}
	r := newRelay(t, memory.New(), Options{}, p.tool())
	req := SubmitRequest{IdempotencyKey: "same", Calls: calls("probe", `{}`)}

	const n = 10
	var wg sync.WaitGroup
	ids := make([]string, n)
	createdCount := atomic.Int64{}
	for i := range n {
		wg.Go(func() {
			got, created, err := submitAndRun(context.Background(), r, req)
			if err != nil {
				t.Error(err)
				return
			}
			if created {
				createdCount.Add(1)
			}
			if got.Status != task.StatusCompleted {
				t.Errorf("status = %s", got.Status)
			}
			ids[i] = got.ID // each goroutine writes its own index: no race
		})
	}
	wg.Wait()
	if createdCount.Load() != 1 {
		t.Errorf("created %d times, want 1", createdCount.Load())
	}
	if p.calls.Load() != 1 {
		t.Errorf("probe ran %d times, want 1", p.calls.Load())
	}
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("different ids: %v", ids)
		}
	}
}

func TestSubmitValidation(t *testing.T) {
	r := newRelay(t, memory.New(), Options{})
	for name, req := range map[string]SubmitRequest{
		"unknown tool": {Calls: calls("rm_rf", `{}`)},
		"no calls":     {},
		"bad args":     {Calls: calls("sha256", `"text"`)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := submitAndRun(context.Background(), r, req); !errors.Is(err, task.ErrInvalidRequest) {
				t.Errorf("err = %v, want ErrInvalidRequest", err)
			}
		})
	}
}

func TestCallerCancelDoesNotAbortTask(t *testing.T) {
	r := newRelay(t, memory.New(), Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	// The caller gives up after 10ms; the task needs 50ms and must still finish.
	got, _, err := submitAndRun(ctx, r, SubmitRequest{Calls: calls("sleep", `{"ms":50}`)})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != task.StatusCompleted {
		t.Errorf("status = %s, want completed", got.Status)
	}
}

func TestTaskTimeout(t *testing.T) {
	r := newRelay(t, memory.New(), Options{TaskTimeout: 30 * time.Millisecond, MaxParallel: 1})
	got, _, err := submitAndRun(context.Background(), r, SubmitRequest{Calls: calls(
		"sleep", `{"ms":5000}`, // interrupted by the deadline
		"sleep", `{"ms":1}`, // never starts: limit 1, deadline passes first
	)})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != task.StatusFailed {
		t.Fatalf("status = %s, want failed", got.Status)
	}
	if got.Calls[0].Status != task.CallFailed {
		t.Errorf("call 0 = %s, want failed (interrupted)", got.Calls[0].Status)
	}
}

func TestStatusSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "events.jsonl")

	store, err := file.Open(path, file.Options{})
	if err != nil {
		t.Fatal(err)
	}
	before, _, err := submitAndRun(ctx, newRelay(t, store, Options{}), SubmitRequest{
		IdempotencyKey: "k", Calls: calls("sha256", `{"text":"abc"}`, "fail", `{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	store.Close() // "restart"

	store2, err := file.Open(path, file.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()
	after, err := newRelay(t, store2, Options{}).Get(ctx, before.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != task.StatusFailed || after.Version != before.Version ||
		string(after.Calls[0].Output) != string(before.Calls[0].Output) {
		t.Errorf("after restart %+v\nbefore %+v", after, before)
	}
}

func TestRunResumesAfterCrash(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	r := newRelay(t, store, Options{})

	// Write the history a crashed process would leave: created, call 0
	// started, call 0 never finished, call 1 never started.
	created, err := task.NewTask("task_crash", "", calls("sha256", `{"text":"a"}`, "sha256", `{"text":"b"}`), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.append(ctx, "task_crash", 0, created); err != nil {
		t.Fatal(err)
	}
	if _, err := r.append(ctx, "task_crash", 1, task.ToolCallStarted{Index: 0}); err != nil {
		t.Fatal(err)
	}

	got, err := r.Run(ctx, "task_crash")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != task.StatusCompleted {
		t.Fatalf("status = %s", got.Status)
	}
	if got.Calls[0].Attempts != 2 || got.Calls[1].Attempts != 1 {
		t.Errorf("attempts = %d, %d; want 2, 1", got.Calls[0].Attempts, got.Calls[1].Attempts)
	}
}

// flakyStore fails every append after the first `okAppends`.
type flakyStore struct {
	eventstore.Store
	okAppends atomic.Int64
}

func (f *flakyStore) Append(ctx context.Context, s string, v int64, ev ...eventstore.Event) (int64, error) {
	if f.okAppends.Add(-1) < 0 {
		return 0, errors.New("disk on fire")
	}
	return f.Store.Append(ctx, s, v, ev...)
}

func TestStoreFailureLeavesTaskResumable(t *testing.T) {
	ctx := context.Background()
	mem := memory.New()
	flaky := &flakyStore{Store: mem}
	flaky.okAppends.Store(2) // TaskCreated and one ToolCallStarted succeed

	_, _, err := submitAndRun(ctx, newRelay(t, flaky, Options{MaxParallel: 1}), SubmitRequest{
		IdempotencyKey: "k", Calls: calls("sha256", `{"text":"a"}`, "sha256", `{"text":"b"}`),
	})
	if err == nil {
		t.Fatal("Submit succeeded with a failing store")
	}
	open, err := newRelay(t, mem, Options{}).Get(ctx, task.IDForKey("k"))
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range open.Calls {
		if c.Status == task.CallFailed {
			t.Errorf("call %d recorded as failed because of a store error", i)
		}
	}

	// Same key, healthy store: the task finishes from where it stopped.
	got, created, err := submitAndRun(ctx, newRelay(t, mem, Options{}), SubmitRequest{
		IdempotencyKey: "k", Calls: calls("sha256", `{"text":"a"}`, "sha256", `{"text":"b"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if created || got.Status != task.StatusCompleted {
		t.Errorf("created=%v status=%s", created, got.Status)
	}
}

func TestGetUnknown(t *testing.T) {
	r := newRelay(t, memory.New(), Options{})
	if _, err := r.Get(context.Background(), "task_nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get err = %v", err)
	}
	if _, err := r.Events(context.Background(), "task_nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Events err = %v", err)
	}
}

func TestListNewestFirstWithCursor(t *testing.T) {
	ctx := context.Background()
	r := newRelay(t, memory.New(), Options{Now: advancingClock()})
	for _, key := range []string{"one", "two", "three", "four", "five"} {
		if _, _, err := r.Submit(ctx, SubmitRequest{
			IdempotencyKey: key, Calls: calls("sha256", `{"text":"x"}`),
		}); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{
		task.IDForKey("five"), task.IDForKey("four"), task.IDForKey("three"),
		task.IDForKey("two"), task.IDForKey("one"),
	}

	first, err := r.List(ctx, ListRequest{Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(taskIDs(first.Tasks), want[:2]) || first.NextCursor == "" {
		t.Fatalf("first page = %v, cursor %q; want %v", taskIDs(first.Tasks), first.NextCursor, want[:2])
	}
	second, err := r.List(ctx, ListRequest{Limit: 2, Cursor: first.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(taskIDs(second.Tasks), want[2:4]) || second.NextCursor == "" {
		t.Fatalf("second page = %v, cursor %q; want %v", taskIDs(second.Tasks), second.NextCursor, want[2:4])
	}
	third, err := r.List(ctx, ListRequest{Limit: 2, Cursor: second.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(taskIDs(third.Tasks), want[4:]) || third.NextCursor != "" {
		t.Fatalf("third page = %v, cursor %q; want %v and no cursor", taskIDs(third.Tasks), third.NextCursor, want[4:])
	}
}

func TestListDefaultLimit(t *testing.T) {
	ctx := context.Background()
	r := newRelay(t, memory.New(), Options{Now: advancingClock()})
	const total = 25
	for i := range total {
		key := fmt.Sprintf("k-%02d", i)
		if _, _, err := r.Submit(ctx, SubmitRequest{
			IdempotencyKey: key, Calls: calls("sha256", `{"text":"x"}`),
		}); err != nil {
			t.Fatal(err)
		}
	}
	first, err := r.List(ctx, ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Tasks) != DefaultListLimit || first.NextCursor == "" {
		t.Fatalf("default page = %d tasks, cursor %q; want %d tasks and a cursor", len(first.Tasks), first.NextCursor, DefaultListLimit)
	}
	if first.Tasks[0].ID != task.IDForKey("k-24") {
		t.Errorf("first task = %s, want the newest k-24", first.Tasks[0].ID)
	}
	second, err := r.List(ctx, ListRequest{Cursor: first.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Tasks) != total-DefaultListLimit || second.NextCursor != "" {
		t.Fatalf("second page = %d tasks, cursor %q; want %d tasks and no cursor", len(second.Tasks), second.NextCursor, total-DefaultListLimit)
	}
	all, err := r.List(ctx, ListRequest{Limit: MaxListLimit})
	if err != nil {
		t.Fatal(err)
	}
	if len(all.Tasks) != total || all.NextCursor != "" {
		t.Fatalf("max page = %d tasks, cursor %q; want %d tasks and no cursor", len(all.Tasks), all.NextCursor, total)
	}
}

func TestListStatusFilter(t *testing.T) {
	ctx := context.Background()
	r := newRelay(t, memory.New(), Options{Now: advancingClock()})
	submit := func(key string, spec ...string) *task.Task {
		t.Helper()
		tsk, _, err := r.Submit(ctx, SubmitRequest{IdempotencyKey: key, Calls: calls(spec...)})
		if err != nil {
			t.Fatal(err)
		}
		return tsk
	}
	pending := submit("pending", "sha256", `{"text":"x"}`)
	completed := submit("completed", "sha256", `{"text":"x"}`)
	if _, err := r.Run(ctx, completed.ID); err != nil {
		t.Fatal(err)
	}
	failed := submit("failed", "fail", `{}`)
	if _, err := r.Run(ctx, failed.ID); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		status task.Status
		want   []string
	}{
		{"all", "", []string{failed.ID, completed.ID, pending.ID}},
		{"pending", task.StatusPending, []string{pending.ID}},
		{"completed", task.StatusCompleted, []string{completed.ID}},
		{"failed", task.StatusFailed, []string{failed.ID}},
		{"running", task.StatusRunning, []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := r.List(ctx, ListRequest{Status: tt.status})
			if err != nil {
				t.Fatal(err)
			}
			if got.Tasks == nil {
				t.Error("Tasks is nil, want an empty slice in JSON")
			}
			if !slices.Equal(taskIDs(got.Tasks), tt.want) {
				t.Errorf("tasks = %v, want %v", taskIDs(got.Tasks), tt.want)
			}
		})
	}
}

func TestListEqualTimesTieBreakByIDDescending(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r := newRelay(t, memory.New(), Options{Now: func() time.Time { return now }})
	var ids []string
	for _, key := range []string{"a", "b", "c"} {
		if _, _, err := r.Submit(ctx, SubmitRequest{
			IdempotencyKey: key, Calls: calls("sha256", `{"text":"x"}`),
		}); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.IDForKey(key))
	}
	slices.Sort(ids)
	slices.Reverse(ids)
	got, err := r.List(ctx, ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(taskIDs(got.Tasks), ids) {
		t.Errorf("tasks = %v, want %v", taskIDs(got.Tasks), ids)
	}
}

func TestListRejectsBadInput(t *testing.T) {
	r := newRelay(t, memory.New(), Options{})
	tests := []struct {
		name string
		req  ListRequest
	}{
		{"negative limit", ListRequest{Limit: -1}},
		{"limit too big", ListRequest{Limit: MaxListLimit + 1}},
		{"unknown status", ListRequest{Status: "bogus"}},
		{"bad cursor", ListRequest{Cursor: "not a cursor"}},
		{"cursor without position", ListRequest{Cursor: "e30"}}, // {}
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := r.List(context.Background(), tt.req); !errors.Is(err, task.ErrInvalidRequest) {
				t.Errorf("err = %v, want task.ErrInvalidRequest", err)
			}
		})
	}
}

func TestShutdownInterruptsAndLeavesCallsOpen(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	r := newRelay(t, store, Options{})

	errCh := make(chan error, 1)
	go func() {
		_, _, err := submitAndRun(ctx, r, SubmitRequest{IdempotencyKey: "long", Calls: calls("sleep", `{"ms":5000}`)})
		errCh <- err
	}()
	// Wait until the call has started.
	id := task.IDForKey("long")
	deadline := time.Now().Add(2 * time.Second)
	for {
		if tk, err := r.Get(ctx, id); err == nil && tk.Status == task.StatusRunning {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("task never started")
		}
		time.Sleep(5 * time.Millisecond)
	}

	sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := r.Shutdown(sctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := <-errCh; !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("Submit err = %v, want ErrShuttingDown", err)
	}
	if _, err := r.Run(ctx, id); !errors.Is(err, ErrShuttingDown) {
		t.Errorf("Run after Shutdown err = %v", err)
	}

	// The call was interrupted, not failed: a new process finishes it.
	tk, _ := r.Get(ctx, id)
	if tk.Calls[0].Status != task.CallRunning {
		t.Fatalf("call status = %s, want running (open)", tk.Calls[0].Status)
	}
	r2 := newRelay(t, store, Options{})
	_, _, err := submitAndRun(ctx, r2, SubmitRequest{IdempotencyKey: "long", Calls: calls("sleep", `{"ms":1}`)})
	if !errors.Is(err, ErrIdempotencyMismatch) {
		t.Fatalf("different body must still be rejected, got %v", err)
	}
	r2.taskTimeout = 50 * time.Millisecond // keep the resumed 5s sleep short
	tk, err = r2.Run(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if tk.Status != task.StatusFailed || tk.Calls[0].Attempts != 2 || tk.FailReason != "task timed out after 50ms" {
		t.Errorf("resumed task = %s attempts=%d reason=%q", tk.Status, tk.Calls[0].Attempts, tk.FailReason)
	}
}

func TestShutdownWhenIdle(t *testing.T) {
	r := newRelay(t, memory.New(), Options{})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := submitAndRun(ctx, r, SubmitRequest{Calls: calls("sha256", `{}`)}); !errors.Is(err, ErrShuttingDown) {
		t.Errorf("Submit after Shutdown err = %v", err)
	}
}

func TestSubmitQueuesAndReturnsAtOnce(t *testing.T) {
	ctx := context.Background()
	q := inproc.New()
	p := &probe{}
	r := newRelay(t, memory.New(), Options{Queue: q}, p.tool())

	got, created, err := r.Submit(ctx, SubmitRequest{IdempotencyKey: "q", Calls: calls("probe", `{}`)})
	if err != nil || !created || got.Status != task.StatusPending {
		t.Fatalf("Submit = %+v, %v, %v; want a pending, created task", got, created, err)
	}
	if p.calls.Load() != 0 {
		t.Error("Submit ran the task itself")
	}
	msg, err := q.Claim(ctx)
	if err != nil || msg.TaskID != got.ID {
		t.Fatalf("queue holds %+v, %v; want task %s", msg, err, got.ID)
	}
	if err := q.Done(ctx, msg); err != nil {
		t.Fatal(err)
	}

	// A finished task is not queued again on a retried Submit.
	if _, err := r.Run(ctx, got.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Submit(ctx, SubmitRequest{IdempotencyKey: "q", Calls: calls("probe", `{}`)}); err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if msg, err := q.Claim(ctx); !errors.Is(err, queue.ErrClosed) {
		t.Errorf("a finished task was queued again: %+v", msg)
	}
}

func TestResumeOpenQueuesOnlyOpenTasks(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	first := newRelay(t, store, Options{})
	done, _, err := submitAndRun(ctx, first, SubmitRequest{IdempotencyKey: "done", Calls: calls("sha256", `{}`)})
	if err != nil {
		t.Fatal(err)
	}
	open, _, err := first.Submit(ctx, SubmitRequest{IdempotencyKey: "open", Calls: calls("sha256", `{}`)})
	if err != nil {
		t.Fatal(err)
	}

	// "Restart": a new relay on the same store with an empty queue.
	q := inproc.New()
	second := newRelay(t, store, Options{Queue: q})
	n, err := second.ResumeOpen(ctx)
	if err != nil || n != 1 {
		t.Fatalf("ResumeOpen = %d, %v; want 1", n, err)
	}
	msg, err := q.Claim(ctx)
	if err != nil || msg.TaskID != open.ID || msg.TaskID == done.ID {
		t.Fatalf("queued %+v, %v; want only %s", msg, err, open.ID)
	}
}

func TestWait(t *testing.T) {
	ctx := context.Background()
	r := newRelay(t, memory.New(), Options{PollInterval: time.Millisecond})
	tsk, _, err := r.Submit(ctx, SubmitRequest{Calls: calls("sha256", `{}`)})
	if err != nil {
		t.Fatal(err)
	}

	// Not run yet, and the caller's ctx is already over: the latest state.
	over, cancel := context.WithCancel(ctx)
	cancel()
	got, err := r.Wait(over, tsk.ID)
	if err != nil || got.Status != task.StatusPending {
		t.Fatalf("Wait on an ended ctx = %+v, %v; want pending", got, err)
	}

	// Run in the background (what a worker does); Wait sees it finish.
	ran := make(chan error, 1)
	go func() {
		_, err := r.Run(ctx, tsk.ID)
		ran <- err
	}()
	got, err = r.Wait(ctx, tsk.ID)
	if err != nil || got.Status != task.StatusCompleted {
		t.Fatalf("Wait = %+v, %v; want completed", got, err)
	}
	if err := <-ran; err != nil {
		t.Fatal(err)
	}
	if _, err := r.Wait(ctx, "task_nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Wait on a missing task = %v", err)
	}
}

// A tool with its own, longer timeout gets it for the whole task: the
// agent loop needs minutes where the relay default is seconds. The tool
// reads its deadline instead of waiting for it, so nothing here sleeps.
func TestToolTimeoutExtendsTheTask(t *testing.T) {
	var left atomic.Int64
	slow := tools.Tool{
		Name: "slow", Timeout: time.Hour,
		Run: func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
			if deadline, ok := ctx.Deadline(); ok {
				left.Store(int64(time.Until(deadline)))
			}
			return json.RawMessage(`{}`), nil
		},
	}
	r := newRelay(t, memory.New(), Options{TaskTimeout: time.Second}, slow)
	tsk, _, err := submitAndRun(context.Background(), r, SubmitRequest{
		Calls: []task.Call{{Tool: "slow"}, {Tool: "sha256", Args: json.RawMessage(`{"text":"x"}`)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if tsk.Status != task.StatusCompleted {
		t.Fatalf("status %s (%s)", tsk.Status, tsk.FailReason)
	}
	if got := time.Duration(left.Load()); got < 30*time.Minute {
		t.Fatalf("the tool had %s left; want about the tool's hour, not the relay's second", got)
	}
}

// smallStore refuses, as DynamoDB does over 400 KB, any ToolCallFinished
// that carries an output.
type smallStore struct{ eventstore.Store }

func (s smallStore) Append(ctx context.Context, stream string, expected int64, events ...eventstore.Event) (int64, error) {
	for _, event := range events {
		if event.Type == task.TypeToolCallFinished && bytes.Contains(event.Data, []byte(`"output"`)) {
			return 0, fmt.Errorf("%w: test limit", eventstore.ErrTooLarge)
		}
	}
	return s.Store.Append(ctx, stream, expected, events...)
}

// A result the store cannot keep is recorded as a failed call, so the task
// ends instead of running again on every retry and restart.
func TestResultTooLargeFailsTheCall(t *testing.T) {
	r := newRelay(t, smallStore{memory.New()}, Options{})
	got, _, err := submitAndRun(context.Background(), r, SubmitRequest{Calls: calls("sha256", `{"text":"abc"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != task.StatusFailed || !strings.Contains(got.Calls[0].Error, "too large") {
		t.Fatalf("status %s, call error %q; want failed, too large", got.Status, got.Calls[0].Error)
	}
}
