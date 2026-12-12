package httpapi

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
	reg, err := tools.NewRegistry(tools.Builtins()...)
	if err != nil {
		t.Fatal(err)
	}
	jobs := inproc.New()
	rl, err := relay.New(relay.Options{Store: memory.New(), Queue: jobs, Tools: reg})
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
