package relay

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/task"
	"github.com/zima-oss/agentrelay/internal/tools"
)

// TestMain fails the package if any test leaves a goroutine running.
func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// probe is a test tool that counts calls and the peak number of calls
// running at the same time.
type probe struct {
	calls, running, peak atomic.Int64
	delay                time.Duration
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
		select {
		case <-time.After(p.delay):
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
	r, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func calls(spec ...string) []task.Call {
	out := make([]task.Call, 0, len(spec)/2)
	for i := 0; i < len(spec); i += 2 {
		out = append(out, task.Call{Tool: spec[i], Args: json.RawMessage(spec[i+1])})
	}
	return out
}

func TestSubmitRunsAllCalls(t *testing.T) {
	r := newRelay(t, eventstore.NewMemory(), Options{})
	got, created, err := r.Submit(context.Background(), SubmitRequest{Calls: calls(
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
	r := newRelay(t, eventstore.NewMemory(), Options{})
	got, _, err := r.Submit(context.Background(), SubmitRequest{Calls: calls(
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

func TestParallelismIsBounded(t *testing.T) {
	p := &probe{delay: 30 * time.Millisecond}
	r := newRelay(t, eventstore.NewMemory(), Options{MaxParallel: 2}, p.tool())
	start := time.Now()
	got, _, err := r.Submit(context.Background(), SubmitRequest{Calls: calls(
		"probe", `{}`, "probe", `{}`, "probe", `{}`, "probe", `{}`, "probe", `{}`, "probe", `{}`,
	)})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != task.StatusCompleted {
		t.Fatalf("status = %s", got.Status)
	}
	if peak := p.peak.Load(); peak != 2 {
		t.Errorf("peak concurrency = %d, want 2", peak)
	}
	// 6 calls, 2 at a time, 30ms each: about 90ms. Sequential would be 180ms.
	if d := time.Since(start); d > 170*time.Millisecond {
		t.Errorf("took %s; calls did not run in parallel", d)
	}
}

func TestIdempotentSubmit(t *testing.T) {
	p := &probe{}
	r := newRelay(t, eventstore.NewMemory(), Options{}, p.tool())
	ctx := context.Background()
	req := SubmitRequest{IdempotencyKey: "order-42", Calls: calls("probe", `{}`, "sha256", `{"text":"a"}`)}

	first, created, err := r.Submit(ctx, req)
	if err != nil || !created {
		t.Fatalf("first submit: created=%v err=%v", created, err)
	}
	// Same request, JSON formatted differently: still the same request.
	req.Calls[1].Args = json.RawMessage(`{ "text" : "a" }`)
	second, created, err := r.Submit(ctx, req)
	if err != nil || created {
		t.Fatalf("second submit: created=%v err=%v", created, err)
	}
	if first.ID != second.ID || first.Version != second.Version {
		t.Errorf("first %s v%d, second %s v%d", first.ID, first.Version, second.ID, second.Version)
	}
	if n := p.calls.Load(); n != 1 {
		t.Errorf("probe ran %d times, want 1", n)
	}

	_, _, err = r.Submit(ctx, SubmitRequest{IdempotencyKey: "order-42", Calls: calls("sha256", `{"text":"b"}`)})
	if !errors.Is(err, ErrIdempotencyMismatch) {
		t.Errorf("different body, same key: err = %v", err)
	}
}

func TestConcurrentDuplicateSubmitsRunOnce(t *testing.T) {
	p := &probe{delay: 20 * time.Millisecond}
	r := newRelay(t, eventstore.NewMemory(), Options{}, p.tool())
	req := SubmitRequest{IdempotencyKey: "same", Calls: calls("probe", `{}`)}

	const n = 10
	var wg sync.WaitGroup
	ids := make([]string, n)
	createdCount := atomic.Int64{}
	for i := range n {
		wg.Go(func() {
			got, created, err := r.Submit(context.Background(), req)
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
	r := newRelay(t, eventstore.NewMemory(), Options{})
	for name, req := range map[string]SubmitRequest{
		"unknown tool": {Calls: calls("rm_rf", `{}`)},
		"no calls":     {},
		"bad args":     {Calls: calls("sha256", `"text"`)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := r.Submit(context.Background(), req); !errors.Is(err, task.ErrInvalidRequest) {
				t.Errorf("err = %v, want ErrInvalidRequest", err)
			}
		})
	}
}

func TestCallerCancelDoesNotAbortTask(t *testing.T) {
	r := newRelay(t, eventstore.NewMemory(), Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	// The caller gives up after 10ms; the task needs 50ms and must still finish.
	got, _, err := r.Submit(ctx, SubmitRequest{Calls: calls("sleep", `{"ms":50}`)})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != task.StatusCompleted {
		t.Errorf("status = %s, want completed", got.Status)
	}
}

func TestTaskTimeout(t *testing.T) {
	r := newRelay(t, eventstore.NewMemory(), Options{TaskTimeout: 30 * time.Millisecond, MaxParallel: 1})
	got, _, err := r.Submit(context.Background(), SubmitRequest{Calls: calls(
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

	store, err := eventstore.OpenFile(path, eventstore.FileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	before, _, err := newRelay(t, store, Options{}).Submit(ctx, SubmitRequest{
		IdempotencyKey: "k", Calls: calls("sha256", `{"text":"abc"}`, "fail", `{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	store.Close() // "restart"

	store2, err := eventstore.OpenFile(path, eventstore.FileOptions{})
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
	store := eventstore.NewMemory()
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
	mem := eventstore.NewMemory()
	flaky := &flakyStore{Store: mem}
	flaky.okAppends.Store(2) // TaskCreated and one ToolCallStarted succeed

	_, _, err := newRelay(t, flaky, Options{MaxParallel: 1}).Submit(ctx, SubmitRequest{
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
	got, created, err := newRelay(t, mem, Options{}).Submit(ctx, SubmitRequest{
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
	r := newRelay(t, eventstore.NewMemory(), Options{})
	if _, err := r.Get(context.Background(), "task_nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get err = %v", err)
	}
	if _, err := r.Events(context.Background(), "task_nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Events err = %v", err)
	}
}

func TestShutdownInterruptsAndLeavesCallsOpen(t *testing.T) {
	ctx := context.Background()
	store := eventstore.NewMemory()
	r := newRelay(t, store, Options{})

	errCh := make(chan error, 1)
	go func() {
		_, _, err := r.Submit(ctx, SubmitRequest{IdempotencyKey: "long", Calls: calls("sleep", `{"ms":5000}`)})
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
	_, _, err := r2.Submit(ctx, SubmitRequest{IdempotencyKey: "long", Calls: calls("sleep", `{"ms":1}`)})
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
	r := newRelay(t, eventstore.NewMemory(), Options{})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Submit(ctx, SubmitRequest{Calls: calls("sha256", `{}`)}); !errors.Is(err, ErrShuttingDown) {
		t.Errorf("Submit after Shutdown err = %v", err)
	}
}
