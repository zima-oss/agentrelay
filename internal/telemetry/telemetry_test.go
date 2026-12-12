package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestOffWithoutEndpoint(t *testing.T) {
	tel, err := New(context.Background(), "", "agentrelay", "test")
	if err != nil {
		t.Fatal(err)
	}
	_, span := tel.Tracer("test").Start(context.Background(), "x")
	if span.SpanContext().IsValid() {
		t.Error("a span was recorded with tracing off")
	}
	span.End()
	if err := tel.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestExportsToEndpoint runs a fake OTLP collector: an HTTP server that
// records what reaches /v1/traces. Shutdown flushes the batcher, so the
// span has arrived by the time it returns: no waiting.
func TestExportsToEndpoint(t *testing.T) {
	var mu sync.Mutex
	var got []string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, r.Method+" "+r.URL.Path+" "+r.Header.Get("Content-Type"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	tel, err := New(context.Background(), collector.URL+"/v1/traces", "agentrelay", "test")
	if err != nil {
		t.Fatal(err)
	}
	_, span := tel.Tracer("test").Start(context.Background(), "x")
	if !span.SpanContext().IsValid() {
		t.Fatal("no span recorded")
	}
	span.End()
	if err := tel.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0] != "POST /v1/traces application/x-protobuf" {
		t.Errorf("collector got %q", got)
	}
}
