package worker

import (
	"context"
	"errors"
	"sync"
	"testing"

	"go.uber.org/goleak"

	"github.com/zima-oss/agentrelay/internal/queue/inproc"
	"github.com/zima-oss/agentrelay/internal/task"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// fakeRunner fails a task's first `failures[id]` runs, then succeeds, and
// reports every run on a channel.
type fakeRunner struct {
	mu       sync.Mutex
	failures map[string]int
	runs     chan string
}

func (f *fakeRunner) Run(_ context.Context, id string) (*task.Task, error) {
	f.mu.Lock()
	fail := f.failures[id] > 0
	f.failures[id]--
	f.mu.Unlock()
	f.runs <- id
	if fail {
		return nil, errors.New("store hiccup")
	}
	return &task.Task{ID: id, Status: task.StatusCompleted}, nil
}

// serve starts Serve and returns a stop function that waits for it.
func serve(t *testing.T, opts Options) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, opts) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}

func TestRunsQueuedTasks(t *testing.T) {
	q := inproc.New()
	runner := &fakeRunner{failures: map[string]int{}, runs: make(chan string, 10)}
	stop := serve(t, Options{Queue: q, Runner: runner, Concurrency: 2})
	defer stop()

	ctx := context.Background()
	for _, id := range []string{"a", "b", "c"} {
		if err := q.Enqueue(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	for range 3 {
		seen[<-runner.runs] = true
	}
	if len(seen) != 3 {
		t.Errorf("ran %v, want a, b and c", seen)
	}
}

func TestRetriesThenGivesUp(t *testing.T) {
	q := inproc.New()
	// "flaky" fails once then works; "broken" fails more often than MaxAttempts.
	runner := &fakeRunner{failures: map[string]int{"flaky": 1, "broken": 99}, runs: make(chan string, 20)}
	stop := serve(t, Options{Queue: q, Runner: runner, Concurrency: 1, MaxAttempts: 3})
	defer stop()

	ctx := context.Background()
	for _, id := range []string{"flaky", "broken", "last"} {
		if err := q.Enqueue(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	// One worker, so runs are in queue order with retries at the back:
	// flaky, broken, last, flaky(ok), broken, broken(3rd: given up).
	counts := map[string]int{}
	for counts["flaky"] < 2 || counts["broken"] < 3 || counts["last"] < 1 {
		counts[<-runner.runs]++
	}
	// Nothing is left: a fourth "broken" run would need a message that was dropped.
	if err := q.Enqueue(ctx, "sentinel"); err != nil {
		t.Fatal(err)
	}
	if id := <-runner.runs; id != "sentinel" {
		t.Errorf("after giving up, ran %q; want the sentinel", id)
	}
	if counts["flaky"] != 2 || counts["broken"] != 3 || counts["last"] != 1 {
		t.Errorf("runs = %v", counts)
	}
}

func TestStopsWhenQueueCloses(t *testing.T) {
	q := inproc.New()
	done := make(chan error, 1)
	go func() {
		done <- Serve(context.Background(), Options{Queue: q, Runner: &fakeRunner{failures: map[string]int{}, runs: make(chan string)}})
	}()
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Errorf("Serve = %v", err)
	}
}

func TestRequiresQueueAndRunner(t *testing.T) {
	if err := Serve(context.Background(), Options{}); err == nil {
		t.Error("Serve without a queue and runner must fail")
	}
}
