package relay

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/zima-oss/agentrelay/internal/eventstore/memory"
	"github.com/zima-oss/agentrelay/internal/task"
)

// TestOneTracePerTask checks the shape Jaeger shows: task.submit is the
// root, task.run its child (continued from the traceparent stored in
// TaskCreated, as a worker in another process would), each tool call a
// child of task.run.
func TestOneTracePerTask(t *testing.T) {
	ctx := context.Background()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = provider.Shutdown(ctx) })
	store := memory.New()

	submitter := newRelay(t, store, Options{Tracer: provider.Tracer("test")})
	submitted, _, err := submitter.Submit(ctx, SubmitRequest{Calls: calls("sha256", `{}`, "fail", `{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if submitted.TraceParent == "" {
		t.Fatal("TaskCreated has no traceparent")
	}

	// A different relay, a fresh context: nothing links the two but the store.
	worker := newRelay(t, store, Options{Tracer: provider.Tracer("test")})
	if _, err := worker.Run(ctx, submitted.ID); err != nil {
		t.Fatal(err)
	}

	spans := map[string]sdktrace.ReadOnlySpan{}
	for _, span := range recorder.Ended() {
		spans[span.Name()] = span
	}
	submit, run := spans["task.submit"], spans["task.run"]
	if submit == nil || run == nil || spans["tool sha256"] == nil || spans["tool fail"] == nil {
		t.Fatalf("spans = %v", names(recorder.Ended()))
	}
	traceID := submit.SpanContext().TraceID()
	if run.Parent().SpanID() != submit.SpanContext().SpanID() || run.SpanContext().TraceID() != traceID {
		t.Error("task.run is not a child of task.submit")
	}
	for _, name := range []string{"tool sha256", "tool fail"} {
		if spans[name].Parent().SpanID() != run.SpanContext().SpanID() {
			t.Errorf("%s is not a child of task.run", name)
		}
	}
	if got := spans["tool fail"].Status().Code.String(); got != "Error" {
		t.Errorf("failed tool span status = %s", got)
	}
	if !hasAttr(run, "task.status", string(task.StatusFailed)) {
		t.Errorf("task.run attributes = %v", run.Attributes())
	}
}

func names(spans []sdktrace.ReadOnlySpan) []string {
	out := make([]string, len(spans))
	for i, s := range spans {
		out[i] = s.Name()
	}
	return out
}

func hasAttr(span sdktrace.ReadOnlySpan, key, value string) bool {
	for _, kv := range span.Attributes() {
		if string(kv.Key) == key && kv.Value.AsString() == value {
			return true
		}
	}
	return false
}

// With tracing off (the default no-op tracer) nothing is stored.
func TestNoTraceParentWhenTracingIsOff(t *testing.T) {
	r := newRelay(t, memory.New(), Options{})
	got, _, err := r.Submit(context.Background(), SubmitRequest{Calls: calls("sha256", `{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if got.TraceParent != "" || trace.SpanContextFromContext(context.Background()).IsValid() {
		t.Errorf("traceparent = %q", got.TraceParent)
	}
}
