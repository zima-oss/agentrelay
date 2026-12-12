package sandbox

import (
	"context"
	"errors"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestTracedRecordsTheRun(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	broken := errors.New("daemon down")
	runner := Traced(RunnerFunc(func(_ context.Context, req Request) (Result, error) {
		if req.Code == "broken" {
			return Result{}, broken
		}
		return Result{ExitCode: 3}, nil
	}), provider.Tracer("test"))

	if res, err := runner.Run(context.Background(), Request{Language: Python, Code: "x"}); err != nil || res.ExitCode != 3 {
		t.Fatalf("Run = %+v, %v", res, err)
	}
	if _, err := runner.Run(context.Background(), Request{Language: Node, Code: "broken"}); !errors.Is(err, broken) {
		t.Fatalf("err = %v", err)
	}
	spans := recorder.Ended()
	if len(spans) != 2 || spans[0].Name() != "sandbox.run" {
		t.Fatalf("spans = %d", len(spans))
	}
	if spans[0].Status().Code.String() != "Unset" || spans[1].Status().Code.String() != "Error" {
		t.Errorf("statuses = %s, %s; an exit code is not an error, a broken sandbox is",
			spans[0].Status().Code, spans[1].Status().Code)
	}
	found := false
	for _, kv := range spans[0].Attributes() {
		if kv.Key == "sandbox.exit_code" && kv.Value.AsInt64() == 3 {
			found = true
		}
	}
	if !found {
		t.Errorf("attributes = %v", spans[0].Attributes())
	}
}
