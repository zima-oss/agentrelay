package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/zima-oss/agentrelay/internal/llm"
)

const testKey = "sk-ant-test-0123456789abcdef"

// fakeAPI is a TLS server that answers /v1/messages with canned bodies and
// records what it was sent.
type fakeAPI struct {
	srv *httptest.Server

	mu      sync.Mutex
	bodies  []map[string]any
	headers []http.Header
	answer  func(n int) (int, string) // n-th request (0-based) → status, body
}

func newFakeAPI(t *testing.T, answer func(n int) (int, string)) *fakeAPI {
	t.Helper()
	api := &fakeAPI{answer: answer}
	api.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		api.mu.Lock()
		n := len(api.bodies)
		api.bodies = append(api.bodies, body)
		api.headers = append(api.headers, r.Header.Clone())
		api.mu.Unlock()
		if r.URL.Path != "/v1/messages" {
			http.NotFound(w, r)
			return
		}
		status, out := api.answer(n)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Should-Retry", "false") // keep the SDK from retrying errors
		w.WriteHeader(status)
		_, _ = io.WriteString(w, out)
	}))
	t.Cleanup(api.srv.Close)
	return api
}

func (a *fakeAPI) model(t *testing.T, tracer *sdktrace.TracerProvider) *Model {
	t.Helper()
	opts := Options{APIKey: testKey, BaseURL: a.srv.URL, Transport: a.srv.Client().Transport}
	if tracer != nil {
		opts.Tracer = tracer.Tracer("test")
	}
	model, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return model
}

const toolUseAnswer = `{"id":"msg_1","type":"message","role":"assistant","model":"claude-opus-5-5",
 "content":[{"type":"thinking","thinking":"","signature":"sig-abc"},
            {"type":"text","text":"Let me run it."},
            {"type":"tool_use","id":"toolu_1","name":"run_code","input":{"language":"python","code":"print(6*7)"}}],
 "stop_reason":"tool_use","stop_sequence":null,"usage":{"input_tokens":120,"output_tokens":40}}`

const finalAnswer = `{"id":"msg_2","type":"message","role":"assistant","model":"claude-opus-5-5",
 "content":[{"type":"text","text":"42"}],
 "stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":200,"output_tokens":3}}`

func TestRoundTrip(t *testing.T) {
	api := newFakeAPI(t, func(n int) (int, string) {
		if n == 0 {
			return 200, toolUseAnswer
		}
		return 200, finalAnswer
	})
	recorder := tracetest.NewSpanRecorder()
	model := api.model(t, sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	ctx := context.Background()

	req := llm.Request{
		System: "be brief",
		Tools: []llm.Tool{{Name: "run_code", Description: "runs code",
			Schema: json.RawMessage(`{"type":"object","properties":{"code":{"type":"string"}},"required":["code"]}`)}},
		Messages: []llm.Message{{Role: llm.User, Blocks: []llm.Block{{Kind: llm.Text, Text: "what is 6*7?"}}}},
	}
	first, err := model.Complete(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if first.Stop != llm.StopTool || first.Usage.InputTokens != 120 || first.Usage.OutputTokens != 40 {
		t.Errorf("stop %q usage %+v", first.Stop, first.Usage)
	}
	kinds := []llm.Kind{}
	for _, b := range first.Blocks {
		kinds = append(kinds, b.Kind)
	}
	if fmt.Sprint(kinds) != "[other text tool_use]" {
		t.Fatalf("blocks %v", kinds)
	}
	call := first.Blocks[2]
	if call.ID != "toolu_1" || call.Name != "run_code" || !strings.Contains(string(call.Input), `"print(6*7)"`) {
		t.Errorf("tool call %+v", call)
	}

	// The next turn sends the assistant message back as the API wrote it,
	// thinking signature included, then the tool result.
	req.Messages = append(req.Messages, first.Message(), llm.Message{Role: llm.User, Blocks: []llm.Block{
		{Kind: llm.ToolResult, ID: "toolu_1", Text: "42\n"},
	}})
	second, err := model.Complete(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if second.Text() != "42" || second.Stop != llm.EndTurn {
		t.Errorf("final answer %q stop %q", second.Text(), second.Stop)
	}

	sent := api.bodies[0]
	for key, want := range map[string]string{
		"model": "claude-opus-5-5", "max_tokens": "8000", "fallbacks": "default",
		"output_config": "map[effort:medium]", "system": "[map[text:be brief type:text]]",
	} {
		if got := fmt.Sprint(sent[key]); got != want {
			t.Errorf("request %s = %s, want %s", key, got, want)
		}
	}
	tool := sent["tools"].([]any)[0].(map[string]any)
	if fmt.Sprint(tool["input_schema"]) != "map[properties:map[code:map[type:string]] required:[code] type:object]" {
		t.Errorf("schema sent as %v", tool["input_schema"])
	}
	if got := api.headers[0].Get("Authorization"); got != "Bearer "+testKey {
		t.Errorf("authorization header %q", got)
	}
	if got := api.headers[0].Get("Anthropic-Beta"); got != "server-side-fallback-2026-07-01" {
		t.Errorf("anthropic-beta %q", got)
	}
	replayed, _ := json.Marshal(api.bodies[1]["messages"].([]any)[1])
	if !strings.Contains(string(replayed), `"signature":"sig-abc"`) {
		t.Errorf("thinking block not sent back: %s", replayed)
	}

	spans := recorder.Ended()
	if len(spans) != 2 || spans[0].Name() != "chat claude-opus-5-5" {
		t.Fatalf("spans %d, first %q", len(spans), spans[0].Name())
	}
	attrs := fmt.Sprint(spans[0].Attributes())
	for _, want := range []string{"gen_ai.usage.input_tokens", "120", "tool_use"} {
		if !strings.Contains(attrs, want) {
			t.Errorf("span attributes lack %q: %s", want, attrs)
		}
	}
	for _, span := range spans {
		if strings.Contains(fmt.Sprint(span.Attributes(), span.Events()), testKey) {
			t.Error("the API key is in a span")
		}
	}
}

func TestErrorsAreClassified(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   error
	}{
		{401, llm.ErrAuth}, {402, llm.ErrAuth}, {400, llm.ErrBadRequest}, {404, llm.ErrBadRequest},
		{408, llm.ErrUnavailable}, {409, llm.ErrUnavailable}, {429, llm.ErrUnavailable}, {529, llm.ErrUnavailable},
	} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			api := newFakeAPI(t, func(int) (int, string) {
				return tc.status, `{"type":"error","error":{"type":"some_error","message":"nope"}}`
			})
			_, err := api.model(t, nil).Complete(context.Background(), llm.Request{
				Messages: []llm.Message{{Role: llm.User, Blocks: []llm.Block{{Kind: llm.Text, Text: "hi"}}}},
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("err %v, want %v", err, tc.want)
			}
			if strings.Contains(err.Error(), testKey) {
				t.Error("the API key is in the error")
			}
		})
	}
}

func TestOnlyHTTPS(t *testing.T) {
	for _, base := range []string{"http://api.anthropic.com", "https://user:pw@api.anthropic.com", "api.anthropic.com", "https://", "https://api.anthropic.com/?key=x"} {
		if _, err := New(Options{APIKey: testKey, BaseURL: base}); !errors.Is(err, ErrInsecure) {
			t.Errorf("base %q: err %v, want ErrInsecure", base, err)
		}
	}
	if _, err := New(Options{BaseURL: DefaultBaseURL}); err == nil {
		t.Error("no key must be an error")
	}
}

// A redirect is not followed. net/http would forward the Authorization
// header to the same host, even over plain http.
func TestRedirectIsRefused(t *testing.T) {
	var gotKey sync.Map
	target := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		gotKey.Store("key", r.Header.Get("Authorization"))
	}))
	t.Cleanup(target.Close)
	redirecting := httptest.NewTLSServer(http.RedirectHandler(target.URL+"/v1/messages", http.StatusTemporaryRedirect))
	t.Cleanup(redirecting.Close)
	model, err := New(Options{APIKey: testKey, BaseURL: redirecting.URL, Transport: redirecting.Client().Transport})
	if err != nil {
		t.Fatal(err)
	}
	_, err = model.Complete(context.Background(), llm.Request{
		Messages: []llm.Message{{Role: llm.User, Blocks: []llm.Block{{Kind: llm.Text, Text: "hi"}}}},
	})
	if !errors.Is(err, ErrRedirect) {
		t.Fatalf("err %v, want ErrRedirect", err)
	}
	if key, ok := gotKey.Load("key"); ok {
		t.Fatalf("the redirect target was called (key %q)", key)
	}
}

func TestCancelledContext(t *testing.T) {
	api := newFakeAPI(t, func(int) (int, string) { return 200, finalAnswer })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := api.model(t, nil).Complete(ctx, llm.Request{
		Messages: []llm.Message{{Role: llm.User, Blocks: []llm.Block{{Kind: llm.Text, Text: "hi"}}}},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v, want context.Canceled", err)
	}
}

// The transport refuses plain http whatever URL reaches it, and never
// passes the request on.
func TestTransportRefusesHTTP(t *testing.T) {
	called := false
	next := roundTripFunc(func(*http.Request) (*http.Response, error) { called = true; return nil, nil })
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://api.anthropic.com/v1/messages", nil)
	req.Header.Set("Authorization", "Bearer "+testKey)
	resp, err := (httpsOnly{next: next}).RoundTrip(req)
	if resp != nil {
		resp.Body.Close()
	}
	if !errors.Is(err, ErrInsecure) || called {
		t.Fatalf("err %v, passed on %v", err, called)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
