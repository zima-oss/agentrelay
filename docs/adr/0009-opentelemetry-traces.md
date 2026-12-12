# 9. Traces with OpenTelemetry, one OTLP config, trace context in the journal

Date: 2026-12-12. Status: accepted.

## Context

Everything a task does must be visible in traces, the same way locally (Jaeger) and on AWS
(X-Ray). Since ADR 0008 a task is submitted in one goroutine (or,
later, one Lambda) and run in another, so the usual "context flows down the call stack" does not
connect the two halves.

## Decision

- OpenTelemetry Go SDK, one exporter: OTLP over HTTP, configured only by the standard variables
  `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and `OTEL_SERVICE_NAME`.
  Locally they point at Jaeger (`just jaeger`, Jaeger 2 accepts OTLP natively); on AWS at an
  ADOT collector that exports to X-Ray. No vendor exporter in the binary. Unset: a no-op
  provider, zero cost.
- New dependencies: `go.opentelemetry.io/otel`, `otel/sdk`, `otlptracehttp`, and
  `contrib/.../otelhttp` for the HTTP server span and incoming `traceparent`. They are the
  standard; writing an OTLP client by hand is not a reasonable alternative.
- The provider is passed as a value (`relay.Options.Tracer`, `mcpserver.NewServer`,
  `sandbox.Traced`), not set as the otel global, like the logger.
- Spans: `POST /mcp` (otelhttp) → `mcp tools/call <tool>` (SDK receiving middleware) →
  `task.submit` → `task.run` → `tool <name>` → `sandbox.run` (a decorator over any Runner).
- `TaskCreated` stores the submitter's W3C `traceparent`. `relay.run`, when its ctx has no span
  (a worker), continues that trace. The journal is already the shared state between the two
  halves; the trace context rides along, works across processes and restarts, and needs no
  change to the queue port or SQS message attributes. It is outside `RequestHash`.
- Status: a failed tool call marks its own span as an error; a non-zero exit of sandboxed code
  does not (it is the code's result, recorded as attributes).

## Consequences

- A task resumed after a restart joins the original trace, which may then span hours.
- The batcher exports in the background; spans of the last seconds are flushed by
  `Telemetry.Shutdown`, deferred first in `main` so it runs last.
- Span names include URL paths (`GET /v1/tasks/<id>`): fine for traces, not for metrics.
