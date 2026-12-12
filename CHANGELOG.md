# Changelog

All notable changes are written here. The format is [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and the project uses [Semantic Versioning](https://semver.org/).

## Unreleased

### Added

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

- `POST /v1/tasks` answers `202 Accepted` with the task pending; MCP `submit_task` returns at
  once. Graceful shutdown gives running tasks the grace period, then interrupts them.
- Event store in port layout: `internal/eventstore` (interface, `Streams` added),
  `eventstore/memory`, `eventstore/file`, one contract suite `eventstoretest`.
- Build tag for tests that need AWS is `aws` (was `integration`); `just test` passes no tag,
  `just check` vets and lints with it.
- The graceful-shutdown test waits for the task to exist instead of sleeping.
- CI's `gate` checks the jackstay archive against a pinned SHA-256; setup-go v7.1.0.
