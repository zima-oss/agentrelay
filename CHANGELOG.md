# Changelog

All notable changes are written here. The format is [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and the project uses [Semantic Versioning](https://semver.org/).

## Unreleased

### Added

- AWS compute (ADR 0012): run modes `AGENTRELAY_MODE=local|lambda-http|lambda-worker` in one
  binary; `internal/awslambda` serves the same handler from Function URL events and runs tasks
  from SQS events (`ReportBatchItemFailures`). Bearer-token auth (`AGENTRELAY_AUTH_TOKEN`,
  constant-time) and `*.domain` allowed hosts. Secrets from Secrets Manager
  (`AGENTRELAY_SECRET_ARN`, `internal/secrets`). Traces straight to X-Ray's OTLP endpoint,
  SigV4-signed (`telemetry.SigV4`), flushed after every invocation.
- Fargate sandbox `internal/sandbox/ecs` (`AGENTRELAY_SANDBOX=ecs`): one `RunTask` per run, a
  wrapper that keeps stdout and stderr apart through the log driver, `StopTask` on cancel, code
  capped by ECS's 8192-character overrides. The wrapper runs on the real images under
  `just test-docker`; the contract on Fargate under `just test-aws-sandbox` (by hand).
- Terraform: two Lambda functions (arm64) with a public Function URL and an SQS event source
  mapping, a secret, an isolated sandbox VPC with endpoints behind `sandbox_enabled` (the one
  hourly cost, $0.03/h), ECR repositories, an ECS cluster and task definitions, least-privilege
  roles. `just lambda-build`, `just image-mirror`; `just tf-plan` takes `-var` arguments.

- AWS data plane: event store adapter `internal/eventstore/dynamodb` (one transaction of
  conditional writes per append, retried on `TransactionConflict`) and queue adapter
  `internal/queue/sqs` (long polling, receive count as the attempt, DLQ), both passing the
  shared contracts offline on fakes and, by hand, on real AWS (`just test-aws`, build tag `aws`).
  Switched on by `AGENTRELAY_DYNAMODB_TABLE` and `AGENTRELAY_SQS_QUEUE_URL`.
- Terraform in `infra/terraform`: on-demand DynamoDB table, SQS queue with a dead-letter queue,
  a least-privilege IAM policy, an optional monthly budget; `us-east-1`, tag
  `project=agentrelay`. `just tf-check` validates it; nothing is applied (ADR 0011).

- The agent writes the code: LLM port `internal/llm` with a scripted fake (`llmtest`) and the
  Claude API adapter (`internal/llm/anthropic`, official Go SDK, `claude-opus-5-5`, server-side
  refusal fallbacks); the agent loop `internal/agent` (model writes code, sandbox runs it,
  failures go back, at most `AGENTRELAY_AGENT_RUNS` runs); relay and MCP tool `solve`.
  Key hygiene: `config.Secret` never prints, https only, no redirects, nothing in spans.
  `just test-anthropic` runs the real-API tests by hand.
- Tools may set their own timeout; a task gets the largest among its calls' tools.
- Traces: OpenTelemetry SDK with one OTLP/HTTP exporter configured by the standard
  `OTEL_EXPORTER_OTLP_*` and `OTEL_SERVICE_NAME` variables (`internal/telemetry`); spans for
  each HTTP request (`otelhttp`), MCP method, task submit, task run, tool call and sandbox run.
  The trace context is stored in `TaskCreated` so the worker continues the submitter's trace.
  `just jaeger` runs a pinned Jaeger 2.23.0.
- `just cross`, part of `just check`: build and vet for windows, linux and darwin (amd64, arm64).
- Async tasks: queue port `internal/queue` (contract suite `queuetest`) with the `inproc`
  adapter, workers in `internal/worker` (`AGENTRELAY_WORKERS`, retries, give-up), `relay.Wait`
  and `relay.ResumeOpen`: a restart finishes tasks a crash or shutdown left open.
  MCP `get_task` takes `wait_s`; `run_code` waits for its result.
- Sandbox port `internal/sandbox` (Runner, Request, Result, one contract suite in
  `sandboxtest`) and the `docker` adapter: a fresh container per run with no network, read-only
  root, `nobody`, no capabilities, memory/CPU/pids limits, removed also on timeout; images
  `python:3.14-alpine` and `node:24-alpine` pinned by digest. A process runner exists only for
  tests. Relay tool and MCP tool `run_code`; `just sandbox-pull`, `just test-docker`.
- Event-sourced tasks with idempotent submit (derived task ids, request hash), optimistic locking
  and replay; an in-memory and a JSONL file event store with one contract test suite.
- The relay: tool calls run in parallel with a bound, duplicate submits share one run, interrupted
  calls resume on the next submit, graceful shutdown leaves them open.
- HTTP API: `POST /v1/tasks`, `GET /v1/tasks/{id}`, `GET /v1/tasks/{id}/events`, `GET /healthz`.
- MCP server over stateless Streamable HTTP at `/mcp` (official Go SDK): `list_relay_tools`,
  `submit_task`, `get_task`, `get_task_events`.
- Tooling: jackstay (`jst test gate`, CI check `gate`, profile in `ci/profile/`), golangci-lint,
  govulncheck, gosec, GoReleaser config.
- Host allow-list and cross-origin protection in front of every route (`internal/httpserver`):
  an unknown `Host` gets 421 (DNS rebinding), a browser's cross-site write gets 403;
  `AGENTRELAY_ALLOWED_HOSTS` adds host names.

### Changed

- The event log lock is portable: flock on unix, LockFileEx on Windows (the Windows build failed).
- `TestParallelismIsBounded` no longer measures time.
- `POST /v1/tasks` answers `202 Accepted` with the task pending; MCP `submit_task` returns at
  once. Graceful shutdown gives running tasks the grace period, then interrupts them.
- Event store in port layout: `internal/eventstore` (interface, `Streams` added),
  `eventstore/memory`, `eventstore/file`, one contract suite `eventstoretest`.
- Build tag for tests that need AWS is `aws` (was `integration`); `just test` passes no tag,
  `just check` vets and lints with it.
- The graceful-shutdown test waits for the task to exist instead of sleeping.
- CI's `gate` checks the jackstay archive against a pinned SHA-256; setup-go v7.1.0.
