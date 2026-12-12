// Package telemetry sets up tracing: the OpenTelemetry SDK with one OTLP
// exporter, configured by the standard OTEL_* variables (see config).
//
// One config for every place: locally the endpoint is Jaeger (`just
// jaeger`), on AWS X-Ray's own OTLP endpoint, with requests signed by
// SigV4 (sigv4.go): no collector, no layer.
// With no endpoint, tracing is off and costs nothing: a no-op provider.
//
// The provider is passed around as a value (relay.Options.Tracer, ...), not
// set as the global otel provider, the same rule as for the logger.
package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// Propagator reads and writes W3C trace context (the traceparent header):
// what lets a client's trace continue inside agentrelay, and a task's trace
// continue in the worker that runs it.
var Propagator propagation.TextMapPropagator = propagation.NewCompositeTextMapPropagator(
	propagation.TraceContext{}, propagation.Baggage{})

// Telemetry owns the tracer provider and flushes it on Shutdown.
type Telemetry struct {
	Provider trace.TracerProvider
	shutdown func(context.Context) error
	flush    func(context.Context) error
}

// New builds the provider. endpoint is the full OTLP/HTTP traces URL
// (http://127.0.0.1:4318/v1/traces); empty turns tracing off.
// More exporter options (a signing HTTP client, headers) go in opts.
func New(ctx context.Context, endpoint, service, version string, opts ...otlptracehttp.Option) (*Telemetry, error) {
	if endpoint == "" {
		nothing := func(context.Context) error { return nil }
		return &Telemetry{Provider: noop.NewTracerProvider(), shutdown: nothing, flush: nothing}, nil
	}
	exporter, err := otlptracehttp.New(ctx, append([]otlptracehttp.Option{otlptracehttp.WithEndpointURL(endpoint)}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("telemetry: OTLP exporter: %w", err)
	}
	provider := sdktrace.NewTracerProvider(
		// The batcher sends spans in the background, in batches; a slow or
		// absent collector never blocks a request. Spans still queued at
		// exit are flushed by Shutdown.
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewSchemaless(
			attribute.String("service.name", service),
			attribute.String("service.version", version),
		)),
	)
	return &Telemetry{Provider: provider, shutdown: provider.Shutdown, flush: provider.ForceFlush}, nil
}

// Tracer returns a named tracer (the name is the instrumenting package).
func (t *Telemetry) Tracer(name string) trace.Tracer { return t.Provider.Tracer(name) }

// Shutdown sends the spans still queued and stops the exporter. Call it
// last, after the work that makes spans has stopped.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	if err := t.shutdown(ctx); err != nil {
		return fmt.Errorf("telemetry: shutdown: %w", err)
	}
	return nil
}

// Flush sends the spans queued so far and waits for the export. On Lambda
// it runs at the end of every invocation: the process is frozen as soon as
// the handler returns, and a background batcher would not get to send.
func (t *Telemetry) Flush(ctx context.Context) error {
	if err := t.flush(ctx); err != nil {
		return fmt.Errorf("telemetry: flush: %w", err)
	}
	return nil
}
