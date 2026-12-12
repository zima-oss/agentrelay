package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zima-oss/agentrelay/internal/task"
)

// start runs the whole program in a goroutine, the way main would, and
// returns its base URL and a stop function that acts like SIGTERM.
func start(t *testing.T, env map[string]string) (string, func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	addrCh := make(chan net.Addr, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, func(k string) string { return env[k] }, io.Discard, func(a net.Addr) { addrCh <- a })
	}()
	select {
	case a := <-addrCh:
		return "http://" + a.String(), func() error {
			// srv.Shutdown closes idle connections at once, but treats a
			// connection that never sent a request (the client's transport
			// sometimes dials a spare one) as busy for 5 s. Drop the
			// client's pooled connections first, as a real client going
			// away would.
			http.DefaultClient.CloseIdleConnections()
			cancel()
			select {
			case err := <-done:
				return err
			case <-time.After(5 * time.Second):
				t.Fatal("run did not return after cancel")
				return nil
			}
		}
	case err := <-done:
		cancel()
		t.Fatalf("run exited early: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("server did not start")
	}
	return "", nil
}

type taskJSON struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	Version int    `json:"version"`
}

func getTask(t *testing.T, url string) (int, taskJSON) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var tk taskJSON
	json.NewDecoder(resp.Body).Decode(&tk)
	return resp.StatusCode, tk
}

// TestTaskSurvivesRestart checks the core promise: a task written
// by one process is read back, unchanged, by the next one.
func TestTaskSurvivesRestart(t *testing.T) {
	env := map[string]string{
		"AGENTRELAY_ADDR":      "127.0.0.1:0", // port 0: the OS picks a free port
		"AGENTRELAY_DATA_FILE": filepath.Join(t.TempDir(), "events.jsonl"),
	}

	base, stop := start(t, env)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/v1/tasks",
		strings.NewReader(`{"calls":[{"tool":"sha256","args":{"text":"a"}},{"tool":"sleep","args":{"ms":5}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Idempotency-Key", "restart-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var created taskJSON
	json.NewDecoder(resp.Body).Decode(&created)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || created.Status != "completed" {
		t.Fatalf("POST = %d %+v", resp.StatusCode, created)
	}
	if err := stop(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	base, stop = start(t, env)
	defer stop()
	code, got := getTask(t, base+"/v1/tasks/"+created.ID)
	if code != http.StatusOK || got != created {
		t.Fatalf("after restart: %d %+v, want %+v", code, got, created)
	}
}

func TestGracefulShutdownWaitsForRequest(t *testing.T) {
	env := map[string]string{"AGENTRELAY_ADDR": "127.0.0.1:0", "AGENTRELAY_DATA_FILE": "memory"}
	base, stop := start(t, env)

	// The task runs inside the request, so once the task exists the request is
	// in the handler. An idempotency key makes its id known in advance.
	const key = "graceful-shutdown"
	result := make(chan int, 1)
	go func() {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/v1/tasks",
			strings.NewReader(`{"calls":[{"tool":"sleep","args":{"ms":300}}]}`))
		if err != nil {
			result <- -1
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			result <- -1
			return
		}
		resp.Body.Close()
		result <- resp.StatusCode
	}()
	waitForTask(t, base+"/v1/tasks/"+task.IDForKey(key))

	if err := stop(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if code := <-result; code != http.StatusCreated {
		t.Errorf("in-flight request got %d, want 201: shutdown cut it off", code)
	}
}

// waitForTask polls until the task exists. It waits on a condition, not on a
// guessed duration, so a slow machine only makes it slower, never wrong.
func waitForTask(t *testing.T, url string) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(5 * time.Second)
	for {
		if code, _ := getTask(t, url); code == http.StatusOK {
			return
		}
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatal("the task never appeared: the request did not reach the handler")
		}
	}
}

func TestBadConfigFailsFast(t *testing.T) {
	err := run(context.Background(), func(k string) string {
		if k == "AGENTRELAY_MAX_PARALLEL" {
			return "lots"
		}
		return ""
	}, io.Discard, nil)
	if err == nil || !strings.Contains(err.Error(), "AGENTRELAY_MAX_PARALLEL") {
		t.Fatalf("run() = %v", err)
	}
}

// TestGuardRefusesRebindingAndCrossSite checks that the whole binary refuses
// a Host name nobody configured (DNS rebinding) and a browser's cross-site write.
func TestGuardRefusesRebindingAndCrossSite(t *testing.T) {
	env := map[string]string{"AGENTRELAY_ADDR": "127.0.0.1:0", "AGENTRELAY_DATA_FILE": "memory"}
	base, stop := start(t, env)
	defer func() {
		// Shutdown waits for open connections; drop the client's idle ones first.
		http.DefaultClient.CloseIdleConnections()
		if err := stop(); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}()
	requests := []struct {
		name       string
		method     string
		host       string // empty: the listen address
		header     map[string]string
		wantStatus int
	}{
		{name: "health", method: http.MethodGet, wantStatus: http.StatusOK},
		{name: "a host name nobody configured", method: http.MethodGet, host: "rebound.example.net", wantStatus: http.StatusMisdirectedRequest},
		{name: "a cross-site POST", method: http.MethodPost, header: map[string]string{"Sec-Fetch-Site": "cross-site"}, wantStatus: http.StatusForbidden},
	}
	for _, tt := range requests {
		req, err := http.NewRequestWithContext(t.Context(), tt.method, base+"/healthz", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		if tt.host != "" {
			req.Host = tt.host
		}
		for key, value := range tt.header {
			req.Header.Set(key, value)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		resp.Body.Close()
		if resp.StatusCode != tt.wantStatus {
			t.Errorf("%s: status %d, want %d", tt.name, resp.StatusCode, tt.wantStatus)
		}
	}
}
