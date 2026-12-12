package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"

	"github.com/zima-oss/agentrelay/internal/config"
	"github.com/zima-oss/agentrelay/internal/task"
)

// start runs the whole program in a goroutine, the way main would, and
// returns its base URL and a stop function that acts like SIGTERM.
func start(t *testing.T, env map[string]string) (string, func() error) {
	t.Helper()
	return startLogged(t, env, io.Discard)
}

func startLogged(t *testing.T, env map[string]string, logOut io.Writer) (string, func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	addrCh := make(chan net.Addr, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, func(k string) string { return env[k] }, logOut, func(a net.Addr) { addrCh <- a })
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
	var accepted taskJSON
	json.NewDecoder(resp.Body).Decode(&accepted)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || accepted.Status != "pending" {
		t.Fatalf("POST = %d %+v", resp.StatusCode, accepted)
	}
	created := waitForStatus(t, base+"/v1/tasks/"+accepted.ID, "completed")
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

// post submits a task with an idempotency key and returns its URL.
func post(t *testing.T, base, key, body string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/v1/tasks", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Idempotency-Key", key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST = %d", resp.StatusCode)
	}
	return base + "/v1/tasks/" + task.IDForKey(key)
}

// waitForStatus polls until the task has the given status. It waits on a
// condition, not on a guessed duration, so a slow machine only makes it
// slower, never wrong.
func waitForStatus(t *testing.T, url, status string) taskJSON {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(10 * time.Second)
	for {
		if code, got := getTask(t, url); code == http.StatusOK && got.Status == status {
			return got
		}
		select {
		case <-ticker.C:
		case <-deadline:
			_, got := getTask(t, url)
			t.Fatalf("task never reached %s; last %+v", status, got)
		}
	}
}

// attempts reads how many times each call of a task was started.
func attempts(t *testing.T, url string) []int {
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
	var tk struct{ Calls []struct{ Attempts int } }
	if err := json.NewDecoder(resp.Body).Decode(&tk); err != nil {
		t.Fatal(err)
	}
	out := make([]int, len(tk.Calls))
	for i, c := range tk.Calls {
		out[i] = c.Attempts
	}
	return out
}

// TestGracefulShutdownLetsRunningTaskFinish: a task that is running when
// SIGTERM arrives gets the grace period and finishes before the exit.
func TestGracefulShutdownLetsRunningTaskFinish(t *testing.T) {
	env := map[string]string{
		"AGENTRELAY_ADDR":      "127.0.0.1:0",
		"AGENTRELAY_DATA_FILE": filepath.Join(t.TempDir(), "events.jsonl"),
	}
	base, stop := start(t, env)
	url := post(t, base, "graceful", `{"calls":[{"tool":"sleep","args":{"ms":300}}]}`)
	waitForStatus(t, url, "running")
	if err := stop(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	base, stop = start(t, env)
	defer stop()
	url = base + "/v1/tasks/" + task.IDForKey("graceful")
	if _, got := getTask(t, url); got.Status != "completed" {
		t.Fatalf("after restart: %+v; want completed before the first exit", got)
	}
	if got := attempts(t, url); len(got) != 1 || got[0] != 1 {
		t.Errorf("attempts = %v, want [1]: the call ran once", got)
	}
}

// TestRestartFinishesInterruptedTask checks resume at start: a task
// cut off by a shutdown is finished by the next start without a new submit.
func TestRestartFinishesInterruptedTask(t *testing.T) {
	env := map[string]string{
		"AGENTRELAY_ADDR":             "127.0.0.1:0",
		"AGENTRELAY_DATA_FILE":        filepath.Join(t.TempDir(), "events.jsonl"),
		"AGENTRELAY_SHUTDOWN_TIMEOUT": "1ms", // no grace: running tasks are interrupted
	}
	base, stop := start(t, env)
	url := post(t, base, "interrupted", `{"calls":[{"tool":"sleep","args":{"ms":10000}}]}`)
	waitForStatus(t, url, "running")
	// A 1ms grace may also run out on an open HTTP connection; that
	// "deadline exceeded" is the interruption this test asks for.
	if err := stop(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown: %v", err)
	}

	// Nothing submits again. The resumed run would sleep 10 s, so this
	// start has a short task timeout: the task ends "failed: timed out",
	// which proves it was picked up and run to an end by the new process.
	env["AGENTRELAY_TASK_TIMEOUT"] = "200ms"
	base, stop = start(t, env)
	defer stop()
	url = base + "/v1/tasks/" + task.IDForKey("interrupted")
	waitForStatus(t, url, "failed") // resumed, then cut by the 200ms timeout
	if a := attempts(t, url); len(a) != 1 || a[0] != 2 {
		t.Errorf("attempts = %v, want [2]: interrupted once, resumed once", a)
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

// lockedBuffer is a bytes.Buffer safe for the server's goroutines to write
// while the test reads.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// With a key, solve is registered, and the key appears in no log line,
// even at debug level. The task is empty on purpose: the agent rejects it
// before any request, so the test makes no call to the API.
func TestSolveIsOnWithAKeyThatNeverLogs(t *testing.T) {
	const key = "sk-ant-main-test-secret"
	logs := &lockedBuffer{}
	base, stop := startLogged(t, map[string]string{
		"AGENTRELAY_ADDR": "127.0.0.1:0", "AGENTRELAY_DATA_FILE": "memory",
		"AGENTRELAY_LOG_LEVEL": "debug", "ANTHROPIC_API_KEY": key,
	}, logs)
	url := post(t, base, "solve-empty", `{"calls":[{"tool":"solve","args":{"task":""}}]}`)
	waitForStatus(t, url, "failed")
	resp, err := http.Get(url) //nolint:noctx // a test against its own local server
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "bad agent task") {
		t.Errorf("task = %s", body)
	}
	out := logs.String()
	if !strings.Contains(out, `"solve":true`) {
		t.Errorf("the start line does not say solve is on: %s", out)
	}
	if strings.Contains(out, key) {
		t.Fatal("the API key is in the logs")
	}
}

// With a token, every route but the health check wants it: the same
// handler serves the Function URL on Lambda.
func TestAuthTokenGuardsTheRoutes(t *testing.T) {
	base, stop := start(t, map[string]string{
		"AGENTRELAY_ADDR": "127.0.0.1:0", "AGENTRELAY_DATA_FILE": "memory",
		"AGENTRELAY_AUTH_TOKEN": "0123456789abcdef-token",
	})
	defer stop()
	call := func(method, path, token string) int {
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if code := call(http.MethodPost, "/mcp", ""); code != http.StatusUnauthorized {
		t.Errorf("MCP without a token: %d", code)
	}
	if code := call(http.MethodGet, "/v1/tasks/x", "wrong-token-wrong-token"); code != http.StatusUnauthorized {
		t.Errorf("wrong token: %d", code)
	}
	if code := call(http.MethodGet, "/v1/tasks/x", "0123456789abcdef-token"); code != http.StatusNotFound {
		t.Errorf("right token: %d, want 404 from the route", code)
	}
	if code := call(http.MethodGet, "/healthz", ""); code != http.StatusOK {
		t.Errorf("health: %d", code)
	}
}

// lambda-http refuses to start without a token: its URL is public.
func TestLambdaHTTPNeedsAToken(t *testing.T) {
	err := run(t.Context(), func(k string) string {
		return map[string]string{"AGENTRELAY_MODE": "lambda-http", "AGENTRELAY_DATA_FILE": "memory"}[k]
	}, io.Discard, nil)
	if err == nil || !strings.Contains(err.Error(), "public") {
		t.Fatalf("err %v", err)
	}
}

type secretValue string

func (v secretValue) GetSecretValue(context.Context, *secretsmanager.GetSecretValueInput, ...func(*secretsmanager.Options)) (*secretsmanager.GetSecretValueOutput, error) {
	value := string(v)
	return &secretsmanager.GetSecretValueOutput{SecretString: &value}, nil
}

// The secret fills what the environment left unset, and lambda-http still
// refuses to start when the token it ends up with is missing or short.
func TestApplySecrets(t *testing.T) {
	const arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:x"
	for name, test := range map[string]struct {
		mode, envToken, secret, wantToken, wantKey, wantErr string
	}{
		"secret fills both":  {config.ModeLambdaHTTP, "", `{"anthropic_api_key":"sk-1","auth_token":"0123456789abcdef"}`, "0123456789abcdef", "sk-1", ""}, // gitleaks:allow (test value)
		"environment wins":   {config.ModeLambdaHTTP, "fedcba9876543210", `{"auth_token":"0123456789abcdef"}`, "fedcba9876543210", "", ""},                // gitleaks:allow (test value)
		"no token in secret": {config.ModeLambdaHTTP, "", `{"anthropic_api_key":"sk-1"}`, "", "", "public"},
		"short token":        {config.ModeLambdaHTTP, "", `{"auth_token":"short"}`, "", "", "public"},
		"worker needs none":  {config.ModeLambdaWorker, "", `{"anthropic_api_key":"sk-1"}`, "", "sk-1", ""},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := config.Config{Mode: test.mode, SecretARN: arn, AuthToken: config.NewSecret(test.envToken)}
			err := applySecrets(t.Context(), &cfg, secretValue(test.secret))
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("err %v, want %q", err, test.wantErr)
				}
				return
			}
			if err != nil || cfg.AuthToken.Reveal() != test.wantToken || cfg.AnthropicKey.Reveal() != test.wantKey {
				t.Fatalf("err %v, token %q, key %q", err, cfg.AuthToken.Reveal(), cfg.AnthropicKey.Reveal())
			}
		})
	}
}
