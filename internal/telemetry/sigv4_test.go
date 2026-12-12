package telemetry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
)

// Spans reach the endpoint signed for X-Ray, with the log-group headers,
// and Flush sends them without shutting down (as on Lambda after each
// invocation).
func TestSignedExportAndFlush(t *testing.T) {
	var mu sync.Mutex
	var got []*http.Request
	var bodies []int
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		got, bodies = append(got, r), append(bodies, len(body))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer endpoint.Close()

	signing := SigV4{
		Credentials: credentials.NewStaticCredentialsProvider("AKIDEXAMPLE", "secret", "session"),
		Region:      "us-east-1", Service: "xray",
		Now: func() time.Time { return time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC) },
	}
	tel, err := New(context.Background(), endpoint.URL+"/v1/traces", "agentrelay", "test",
		otlptracehttp.WithHTTPClient(&http.Client{Transport: signing}),
		otlptracehttp.WithHeaders(map[string]string{"x-aws-log-group": "/agentrelay/spans", "x-aws-log-stream": "agentrelay"}))
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Shutdown(context.Background())
	_, span := tel.Tracer("test").Start(context.Background(), "x")
	span.End()
	if err := tel.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || bodies[0] == 0 {
		t.Fatalf("endpoint got %d requests, bodies %v", len(got), bodies)
	}
	req := got[0]
	auth := req.Header.Get("Authorization")
	if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261212/us-east-1/xray/aws4_request") ||
		!strings.Contains(auth, "x-aws-log-group") || req.Header.Get("X-Amz-Date") != "20261212T000000Z" ||
		req.Header.Get("X-Amz-Security-Token") != "session" || req.Header.Get("x-aws-log-stream") != "agentrelay" {
		t.Errorf("headers %v", req.Header)
	}
}

// No credentials, no request: a broken role must not send unsigned spans.
func TestSigV4WithoutCredentials(t *testing.T) {
	called := false
	signing := SigV4{
		Credentials: credentials.NewStaticCredentialsProvider("", "", ""), Region: "us-east-1", Service: "xray",
		Next: roundTrip(func(*http.Request) (*http.Response, error) { called = true; return nil, nil }),
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://xray.us-east-1.amazonaws.com/v1/traces", strings.NewReader("x"))
	resp, err := signing.RoundTrip(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err == nil || called {
		t.Fatalf("err %v, sent %v", err, called)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
