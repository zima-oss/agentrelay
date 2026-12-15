# Changelog

All notable changes are written here. The format is [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- **Task listing.** `GET /v1/tasks` and the MCP `list_tasks` tool return tasks newest first, with
  an optional `status` filter and cursor pagination (`limit`, default 20, max 100; `cursor` from
  the previous page's `next_cursor`).

## [0.1.0] - 2026-12-13

The first release: one end-to-end scenario. An agent hands agentrelay a task; a model writes the
code; agentrelay runs it in a sandbox; every step is an event in a journal that survives restarts
and shows up in traces; and the same binary runs on a laptop and on AWS.

### Added

- **Tasks as event streams.** A task is a batch of tool calls whose history is a stream of events
  (`TaskCreated`, `ToolCallStarted`, `ToolCallFinished`, `TaskCompleted`, `TaskFailed`); its state
  is a replay of them. Submit is idempotent (the task id is derived from the `Idempotency-Key`),
  appends use optimistic locking, and the event decoder is fuzzed.
- **Event store port** with three adapters and one contract suite: a crash-safe JSONL file (the
  default, with a portable lock for Windows, Linux and macOS), memory (tests), and DynamoDB (one
  transaction of conditional writes per append).
- **Async tasks.** Submit queues the task and answers `202 Accepted`; workers run the calls in
  parallel with a bound, and a restart resumes every unfinished task. Queue port with an in-process
  and an SQS adapter (long polling, receive count as the attempt, a dead-letter queue).
- **Interfaces.** MCP over stateless Streamable HTTP at `/mcp` (`list_relay_tools`, `submit_task`,
  `get_task` with `wait_s`, `get_task_events`, `run_code`, `solve`) and a JSON API at `/v1/tasks`.
  A Host allow-list (421 on an unknown host), cross-origin write protection (403), and an optional
  bearer token (`AGENTRELAY_AUTH_TOKEN`).
- **Sandbox.** `run_code` runs Python 3.14 or Node 24 code: locally in a fresh Docker container per
  run (no network, read-only root, user `nobody`, no capabilities, memory, CPU and process limits,
  images pinned by digest), on AWS as one Fargate task per run in a VPC with no way out.
- **The agent loop.** `solve` takes a task in plain words: Claude (`claude-opus-5-5` by default)
  writes a program, the sandbox runs it, a failure goes back to the model, at most
  `AGENTRELAY_AGENT_RUNS` runs. The API key is a secret type that never prints; https only; no
  redirects; spans carry the model, tokens and stop reason only.
- **Traces.** OpenTelemetry with one OTLP/HTTP exporter set by the standard `OTEL_*` variables:
  every request is one trace from `POST /mcp` to `sandbox.run`, and a worker continues the
  submitter's trace across the queue and restarts. Jaeger locally (`just jaeger`); on AWS the spans
  go straight to X-Ray's OTLP endpoint, SigV4-signed.
- **AWS.** Run modes `local`, `lambda-http` (Function URL) and `lambda-worker` (SQS events) in one
  binary; secrets from Secrets Manager. Terraform in `infra/terraform`: two arm64 Lambda functions,
  the DynamoDB table, the SQS queue, the secret, the sandbox VPC, ECR repositories, the ECS cluster
  and task definitions, a least-privilege role per function. About $0.41 a month idle; the sandbox
  endpoints add $0.03 an hour while `sandbox_enabled = true`.
- **Releases.** Binaries for Linux, macOS and Windows on amd64 and arm64 with GoReleaser, each
  archive with the license files of the third-party modules compiled in; a release workflow that
  checks the tag and the gate, attests the archives and publishes them.
- **Development.** The gate (`jst test gate`, CI check `gate`): gofmt, `go mod tidy`, vet,
  golangci-lint, builds for six platforms, `go test -race`, govulncheck, gosec and a 20 s fuzz.
  Contract tests run offline on fakes; the Docker, Claude API and AWS suites run by hand behind
  build tags. Design decisions in `docs/adr/`.

[Unreleased]: https://github.com/zima-oss/agentrelay/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/zima-oss/agentrelay/releases/tag/v0.1.0
