package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/eventstore/memory"
	"github.com/zima-oss/agentrelay/internal/queue/inproc"
	"github.com/zima-oss/agentrelay/internal/relay"
	"github.com/zima-oss/agentrelay/internal/task"
	"github.com/zima-oss/agentrelay/internal/tools"
)

// newServer starts a real HTTP server on a random local port.
// httptest.NewServer is cheap enough to use one per test.
// It returns the relay too: no worker runs here, so a test that wants a
// task's outcome calls Run itself, as a worker would.
func newServer(t *testing.T) (*httptest.Server, *relay.Relay) {
	t.Helper()
	return newServerWithOptions(t, relay.Options{})
}

func newServerWithOptions(t *testing.T, opts relay.Options) (*httptest.Server, *relay.Relay) {
	t.Helper()
	reg, err := tools.NewRegistry(tools.Builtins()...)
	if err != nil {
		t.Fatal(err)
	}
	if opts.Store == nil {
		opts.Store = memory.New()
	}
	if opts.Queue == nil {
		opts.Queue = inproc.New()
	}
	opts.Tools = reg
	rl, err := relay.New(opts)
	if err != nil {
		t.Fatal(err)
	}

	log := slog.New(slog.DiscardHandler)
	mux := http.NewServeMux()
	Register(mux, rl, log)
	mux.HandleFunc("GET /panic", func(http.ResponseWriter, *http.Request) { panic("oops") })
	srv := httptest.NewServer(Middleware(log)(mux))
	t.Cleanup(srv.Close)
	return srv, rl
}

func advancingClock() func() time.Time {
	var tick atomic.Int64
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return func() time.Time { return base.Add(time.Duration(tick.Add(1)) * time.Second) }
}

func do(t *testing.T, method, url, key, body string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, b
}

const okBody = `{"calls":[{"tool":"sha256","args":{"text":"abc"}},{"tool":"text_stats","args":{"text":"hi"}}]}`

type listResponse struct {
	Tasks      []task.Task `json:"tasks"`
	NextCursor string      `json:"next_cursor"`
}

func TestSubmitAndGet(t *testing.T) {
	srv, rl := newServer(t)

	code, hdr, body := do(t, "POST", srv.URL+"/v1/tasks", "key-1", okBody)
	if code != http.StatusAccepted {
		t.Fatalf("POST = %d %s", code, body)
	}
	var accepted task.Task
	if err := json.Unmarshal(body, &accepted); err != nil {
		t.Fatal(err)
	}
	if accepted.Status != task.StatusPending || hdr.Get("Location") != "/v1/tasks/"+accepted.ID {
		t.Fatalf("status=%s location=%s", accepted.Status, hdr.Get("Location"))
	}
	// What the worker would do.
	created, err := rl.Run(t.Context(), accepted.ID)
	if err != nil {
		t.Fatal(err)
	}

	// Retry with the same key: 200, same task, nothing re-run.
	code, _, body = do(t, "POST", srv.URL+"/v1/tasks", "key-1", okBody)
	var again task.Task
	json.Unmarshal(body, &again)
	if code != http.StatusOK || again.ID != created.ID || again.Version != created.Version {
		t.Fatalf("retry = %d id=%s v=%d", code, again.ID, again.Version)
	}

	code, _, body = do(t, "GET", srv.URL+"/v1/tasks/"+created.ID, "", "")
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"status":"completed"`)) {
		t.Fatalf("GET = %d %s", code, body)
	}

	code, _, body = do(t, "GET", srv.URL+"/v1/tasks/"+created.ID+"/events", "", "")
	var ev struct{ Events []eventstore.Record }
	json.Unmarshal(body, &ev)
	if code != http.StatusOK || len(ev.Events) != 6 || ev.Events[0].Type != task.TypeTaskCreated {
		t.Fatalf("events = %d, %d events", code, len(ev.Events))
	}
}

func TestListTasks(t *testing.T) {
	srv, rl := newServerWithOptions(t, relay.Options{Now: advancingClock()})

	// An empty store answers an empty array, not null.
	code, _, body := do(t, "GET", srv.URL+"/v1/tasks", "", "")
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"tasks":[]`)) {
		t.Fatalf("empty list = %d %s", code, body)
	}

	failBody := `{"calls":[{"tool":"fail","args":{}}]}`
	bodies := []string{okBody, okBody, okBody, failBody, okBody}
	ids := make([]string, len(bodies))
	for i, requestBody := range bodies {
		key := fmt.Sprintf("list-%d", i+1)
		code, _, body := do(t, "POST", srv.URL+"/v1/tasks", key, requestBody)
		if code != http.StatusAccepted {
			t.Fatalf("seed %s = %d %s", key, code, body)
		}
		ids[i] = task.IDForKey(key)
	}
	// list-2 completes and list-4 fails; the rest stay pending.
	if _, err := rl.Run(t.Context(), ids[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := rl.Run(t.Context(), ids[3]); err != nil {
		t.Fatal(err)
	}
	// Newest first: list-5, list-4, list-3, list-2, list-1.
	newestFirst := []string{ids[4], ids[3], ids[2], ids[1], ids[0]}

	getPage := func(query string) listResponse {
		t.Helper()
		code, _, body := do(t, "GET", srv.URL+"/v1/tasks"+query, "", "")
		if code != http.StatusOK {
			t.Fatalf("GET /v1/tasks%s = %d %s", query, code, body)
		}
		var page listResponse
		if err := json.Unmarshal(body, &page); err != nil {
			t.Fatal(err)
		}
		return page
	}
	pageIDs := func(page listResponse) []string {
		out := make([]string, len(page.Tasks))
		for i, tsk := range page.Tasks {
			out[i] = tsk.ID
		}
		return out
	}
	checkPage := func(name string, page listResponse, want []string, wantCursor bool) {
		t.Helper()
		if got := pageIDs(page); strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("%s tasks = %v, want %v", name, got, want)
		}
		if (page.NextCursor != "") != wantCursor {
			t.Errorf("%s next_cursor = %q, want cursor %v", name, page.NextCursor, wantCursor)
		}
	}

	first := getPage("?limit=2")
	checkPage("first page", first, newestFirst[:2], true)
	second := getPage("?limit=2&cursor=" + url.QueryEscape(first.NextCursor))
	checkPage("second page", second, newestFirst[2:4], true)
	third := getPage("?limit=2&cursor=" + url.QueryEscape(second.NextCursor))
	checkPage("third page", third, newestFirst[4:], false)

	checkPage("completed", getPage("?status=completed"), []string{ids[1]}, false)
	checkPage("failed", getPage("?status=failed"), []string{ids[3]}, false)
	pendingFirst := getPage("?status=pending&limit=2")
	checkPage("pending first page", pendingFirst, []string{ids[4], ids[2]}, true)
	pendingSecond := getPage("?status=pending&limit=2&cursor=" + url.QueryEscape(pendingFirst.NextCursor))
	checkPage("pending second page", pendingSecond, []string{ids[0]}, false)
}

func TestErrors(t *testing.T) {
	srv, _ := newServer(t)
	// Seed a task for the mismatch case.
	if code, _, b := do(t, "POST", srv.URL+"/v1/tasks", "used", okBody); code != http.StatusAccepted {
		t.Fatalf("seed: %d %s", code, b)
	}

	tests := []struct {
		name, method, path, key, body string
		want                          int
	}{
		{"broken json", "POST", "/v1/tasks", "", `{"calls":`, http.StatusBadRequest},
		{"unknown field", "POST", "/v1/tasks", "", `{"calls":[],"x":1}`, http.StatusBadRequest},
		{"unknown tool", "POST", "/v1/tasks", "", `{"calls":[{"tool":"nope"}]}`, http.StatusBadRequest},
		{"no calls", "POST", "/v1/tasks", "", `{"calls":[]}`, http.StatusBadRequest},
		{"key reused, other body", "POST", "/v1/tasks", "used", `{"calls":[{"tool":"sleep","args":{"ms":1}}]}`, http.StatusUnprocessableEntity},
		{"body too large", "POST", "/v1/tasks", "", `{"calls":[{"tool":"sha256","args":{"text":"` + strings.Repeat("a", maxBodyBytes) + `"}}]}`, http.StatusBadRequest},
		{"missing task", "GET", "/v1/tasks/task_nope", "", "", http.StatusNotFound},
		{"missing events", "GET", "/v1/tasks/task_nope/events", "", "", http.StatusNotFound},
		{"bad list limit", "GET", "/v1/tasks?limit=abc", "", "", http.StatusBadRequest},
		{"list limit too big", "GET", "/v1/tasks?limit=101", "", "", http.StatusBadRequest},
		{"negative list limit", "GET", "/v1/tasks?limit=-1", "", "", http.StatusBadRequest},
		{"bad list status", "GET", "/v1/tasks?status=bogus", "", "", http.StatusBadRequest},
		{"bad list cursor", "GET", "/v1/tasks?cursor=bad", "", "", http.StatusBadRequest},
		{"wrong method", "DELETE", "/v1/tasks/x", "", "", http.StatusMethodNotAllowed},
		{"panic becomes 500", "GET", "/panic", "", "", http.StatusInternalServerError},
		{"health", "GET", "/healthz", "", "", http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, _, body := do(t, tt.method, srv.URL+tt.path, tt.key, tt.body)
			if code != tt.want {
				t.Errorf("%s %s = %d, want %d; body %s", tt.method, tt.path, code, tt.want, body)
			}
		})
	}
}
