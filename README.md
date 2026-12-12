# agentrelay

A Go service that runs tool calls for AI agents as durable tasks.

An agent (Claude Code, or anything that speaks MCP or HTTP) submits a task:
a batch of tool calls. agentrelay runs the calls in parallel, records every
step as an event, and can rebuild the task's state from those events at any
time: after a restart, after a crash in the middle of a run, or on another
machine.

Status: experimental; runs locally.

```
agent ──MCP (Streamable HTTP)──┐
                               ├─> relay ──queue──> worker ──errgroup──> tools (sha256, text_stats, sleep, fail, run_code)
client ──HTTP /v1/tasks────────┘     │                       └─> sandbox: docker run --network none
                                     └──append──> event store (JSONL file now, DynamoDB next)
```

## Quick start

Needs Go 1.27+. `run_code` also needs Docker (Docker Desktop on macOS and Windows, Docker
Engine on Linux) and the two pinned images, pulled once with `just sandbox-pull`.

```bash
go run ./cmd/agentrelay
```

The server listens on `127.0.0.1:8080` and keeps events in `data/events.jsonl`.

Submit a task over HTTP:

```bash
curl -s -X POST localhost:8080/v1/tasks \
  -H 'Idempotency-Key: demo-1' \
  -d '{"calls":[{"tool":"sha256","args":{"text":"hi"}},{"tool":"sleep","args":{"ms":300}},{"tool":"text_stats","args":{"text":"hello world"}}]}'
```

Read it back, then stop the server (Ctrl-C), start it again and read it once more:
the answer is the same, rebuilt from the event log.

```bash
curl -s localhost:8080/v1/tasks/<id>
curl -s localhost:8080/v1/tasks/<id>/events
```

### Connect Claude Code

```bash
claude mcp add --transport http agentrelay http://127.0.0.1:8080/mcp
```

Then ask Claude Code to use agentrelay, for example: "submit one task that hashes
'abc' and counts the words in 'hello world'", or "run this Python in agentrelay". It gets
these MCP tools:

| MCP tool | What it does |
|---|---|
| `list_relay_tools` | tools a task can call, with argument shapes |
| `submit_task` | create a task of 1–32 calls; returns at once, a worker runs them in parallel |
| `get_task` | task state, rebuilt from events; `wait_s` (up to 25) waits for the end |
| `get_task_events` | raw event history |
| `run_code` | run one Python or Node snippet in the sandbox; recorded as a one-call task |

### Solve: a model writes and runs the code

```bash
export ANTHROPIC_API_KEY=...   # the Claude API key; without it the solve tool is off
just sandbox-pull && just run
```

The MCP tool `solve` takes a task in plain words. Claude (`claude-opus-5-5` by default) writes
a Python or Node program and runs it with `run_code` in the sandbox. A failed run's stderr goes
back to the model, which fixes the program. At most `AGENTRELAY_AGENT_RUNS` runs. The task's
journal records the answer, every run and the token usage. The key is never logged or traced
and goes only to an https URL; redirects are refused (ADR 0010). `just test-anthropic` runs the
real-API tests by hand.

### Traces

```bash
just jaeger                                                   # Jaeger, UI on http://127.0.0.1:16686
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 just run
```

Every request is one trace: `POST /mcp` → `mcp tools/call run_code` → `task.submit` →
`task.run` → `tool run_code` → `sandbox.run`. The worker continues the submitter's trace from the
`traceparent` stored in `TaskCreated`, so a task resumed after a restart joins the same trace.
Without an endpoint tracing is off. On AWS the same variables point at an ADOT
collector that forwards to X-Ray.

### The sandbox

`run_code` starts a fresh container per run (`internal/sandbox/docker`): no network, read-only
root file system with a 16 MB `/tmp`, user `nobody`, no capabilities, 256 MB memory, one CPU,
64 processes, 1–20 s timeout (default 10), 64 KiB of output per stream. Images are pinned by
digest: `python:3.14-alpine` and `node:24-alpine`. A non-zero exit code or a timeout is the
code's result; the task fails only when the code could not run.

## HTTP API

| Method and path | Result |
|---|---|
| `POST /v1/tasks` | `202` new task, queued (poll its `Location`), `200` same `Idempotency-Key` seen before, `400` bad request, `422` key reused with a different body |
| `GET /v1/tasks/{id}` | task state |
| `GET /v1/tasks/{id}/events` | event history |
| `GET /healthz` | liveness |
| `POST /mcp` | MCP, stateless Streamable HTTP |

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `AGENTRELAY_ADDR` | `127.0.0.1:8080` | listen address |
| `AGENTRELAY_DATA_FILE` | `data/events.jsonl` | event log; `memory` keeps nothing on disk |
| `AGENTRELAY_MAX_PARALLEL` | `4` | tool calls of one task at once (1–64) |
| `AGENTRELAY_WORKERS` | `4` | tasks at once (1–64) |
| `AGENTRELAY_TASK_TIMEOUT` | `30s` | limit for one task run |
| `AGENTRELAY_SHUTDOWN_TIMEOUT` | `10s` | grace period on SIGTERM: requests and running tasks get this long |
| `AGENTRELAY_LOG_LEVEL` | `info` | `debug` also logs each MCP method |
| `AGENTRELAY_LOG_FORMAT` | `json` | `json` or `text` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | (none) | OTLP/HTTP base URL (`/v1/traces` is added); unset means no tracing |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | (none) | full traces URL; wins over the base URL |
| `OTEL_SERVICE_NAME` | `agentrelay` | service name in traces |
| `ANTHROPIC_API_KEY` | (none) | Claude API key; unset means no `solve` tool. Never logged |
| `ANTHROPIC_BASE_URL` | `https://api.anthropic.com` | Claude API URL; https only |
| `AGENTRELAY_MODEL` | `claude-opus-5-5` | Claude model id |
| `AGENTRELAY_AGENT_RUNS` | `3` | sandbox runs one `solve` may use, 1..64 |
| `AGENTRELAY_ALLOWED_HOSTS` | (none) | more host names clients use, comma-separated; localhost, the listen host and IP addresses are always accepted, any other `Host` gets 421 |

## How it works

- **Event sourcing.** A task has no "status" column. Its history is a stream of
  events (`TaskCreated`, `ToolCallStarted`, `ToolCallFinished`, `TaskCompleted`,
  `TaskFailed`) and the state is a fold over them (`internal/task`).
- **Optimistic locking.** Every append names the version it expects. A stale
  writer gets `ErrConflict` and nothing is written (port `internal/eventstore`,
  adapters `file` and `memory`, one contract suite `eventstoretest`).
- **Async tasks.** Submit records `TaskCreated` and puts the task id on a queue
  (port `internal/queue`, adapter `inproc`); workers (`internal/worker`) claim
  ids and run them. A message is only "task X has work": a duplicate costs one
  read, so at-least-once delivery is safe.
- **Idempotency.** The task id is derived from the `Idempotency-Key`, so
  "create once" is "append the first event to an empty stream", which the
  store checks atomically. The same key with a different body is rejected.
- **Parallel calls.** `errgroup` with `SetLimit` runs the calls; one mutex
  serializes the appends of a task; `singleflight` makes duplicate submits
  share one run (`internal/relay`).
- **Resume.** At start-up every unfinished task goes back on the queue
  (`relay.ResumeOpen`); a call that started but never finished runs again, so
  tools must tolerate being run twice.
- **Graceful shutdown.** SIGTERM stops new connections, waits for in-flight
  requests and task runs, then closes the store (`cmd/agentrelay`).

Design decisions and their trade-offs: [docs/adr](docs/adr).

## Development

Tests run through [jackstay](https://github.com/zima-oss/jackstay): `jackstay.json` declares the
scopes, and CI's `gate` job runs `jst test ci`.

```bash
jst test gate                                                    # every commit: what CI runs
just test                                                        # the tests alone
just check                                                       # gofmt, tidy, vet, golangci-lint
just security                                                    # govulncheck, gosec
just test-docker                                                 # sandbox contract + e2e against Docker
just cross                                                       # build + vet for windows, linux, darwin (in just check)
go test ./internal/task -run='^$' -fuzz=FuzzDecode -fuzztime=30s # fuzz the event decoder
go test ./internal/task -run='^$' -bench=Replay -benchmem        # replay benchmark
```

## Roadmap

Ideas, not promises:

- AWS data: DynamoDB event store, SQS queue, Terraform.
- AWS compute: Lambda serving MCP, sandbox runs on Fargate `RunTask`, traces in X-Ray.
- Release binaries with GoReleaser.
- PostgreSQL event store.
- An A2A server over the same task model.
- Docker Compose with emulators (DynamoDB Local, an SQS emulator) for the AWS adapters.
- A local model server (for example Ollama) as an LLM adapter; Amazon Bedrock if the first real
  model is the Anthropic API.
- microVM sandboxes (Firecracker, gVisor) instead of plain containers.
- A Python eval harness in CI; a load test and the cost per 1000 tasks.

## License

MIT
