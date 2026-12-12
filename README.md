# agentrelay

A Go service that runs tool calls for AI agents as durable tasks.

An agent (Claude Code, or anything that speaks MCP or HTTP) submits a task:
a batch of tool calls. agentrelay runs the calls in parallel, records every
step as an event, and can rebuild the task's state from those events at any
time: after a restart, after a crash in the middle of a run, or on another
machine.

Status: experimental. Runs locally; the same binary is ready for AWS (Lambda behind a Function URL, run_code on Fargate, traces in X-Ray), with the Terraform written but not yet applied.

```
agent ──MCP (Streamable HTTP)──┐
                               ├─> relay ──queue──> worker ──errgroup──> tools (sha256, text_stats, sleep, fail, run_code)
client ──HTTP /v1/tasks────────┘     │                       └─> sandbox: docker run --network none
                                     └──append──> event store (JSONL file or DynamoDB; queue in-process or SQS)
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
Without an endpoint tracing is off. On AWS the traces endpoint is X-Ray's own OTLP endpoint
(`https://xray.us-east-1.amazonaws.com/v1/traces`); requests are signed with SigV4 and the spans
land in the log group `AGENTRELAY_XRAY_LOG_GROUP`.

### On AWS

Terraform in `infra/terraform` makes two Lambda functions from one binary: `http`, behind a public
Function URL with a bearer token, and `worker`, fed by the SQS queue. `run_code` runs as one
Fargate task per run in a VPC with no way out but the VPC endpoints for ECR and Logs. Idle it costs
the secret's $0.40 a month; the endpoints the sandbox needs cost $0.03 an hour and are on only while
`sandbox_enabled = true`. The design and its limits are in ADR 0012.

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
| `AGENTRELAY_DYNAMODB_TABLE` | (none) | keep events in this DynamoDB table instead of the file; region and credentials from the AWS SDK chain (`AWS_REGION`, `AWS_PROFILE`, a role) |
| `AGENTRELAY_SQS_QUEUE_URL` | (none) | hand tasks to workers through this SQS queue (https URL) instead of the in-process queue |
| `AGENTRELAY_ALLOWED_HOSTS` | (none) | more host names clients use, comma-separated; `*.example.com` accepts every name under it; localhost, the listen host and IP addresses are always accepted, any other `Host` gets 421 |
| `AGENTRELAY_AUTH_TOKEN` | (none) | when set (16+ characters), every route but `/healthz` wants `Authorization: Bearer <token>` |
| `AGENTRELAY_MODE` | `local` | `local` (HTTP server), `lambda-http` (Function URL; needs a token), `lambda-worker` (SQS events) |
| `AGENTRELAY_SECRET_ARN` | (none) | Secrets Manager secret, JSON `{"anthropic_api_key", "auth_token"}`; fills those two when unset |
| `AGENTRELAY_SANDBOX` | `docker` | `docker` or `ecs` (Fargate; needs the `AGENTRELAY_ECS_*` settings below) |
| `AGENTRELAY_ECS_CLUSTER`, `_TASK_PYTHON`, `_TASK_NODE`, `_SUBNETS`, `_SECURITY_GROUP`, `_LOG_GROUP` | (none) | the Fargate sandbox: cluster, task definitions, network, log group (Terraform outputs `sandbox_env`) |
| `AGENTRELAY_XRAY_LOG_GROUP` | (none) | with an X-Ray traces endpoint: the log group the spans go to |

## How it works

- **Event sourcing.** A task has no "status" column. Its history is a stream of
  events (`TaskCreated`, `ToolCallStarted`, `ToolCallFinished`, `TaskCompleted`,
  `TaskFailed`) and the state is a fold over them (`internal/task`).
- **Optimistic locking.** Every append names the version it expects. A stale
  writer gets `ErrConflict` and nothing is written (port `internal/eventstore`,
  adapters `file`, `memory` and `dynamodb`, one contract suite `eventstoretest`).
  On DynamoDB an append is one transaction of conditional writes (ADR 0011).
- **Async tasks.** Submit records `TaskCreated` and puts the task id on a queue
  (port `internal/queue`, adapters `inproc` and `sqs`); workers (`internal/worker`) claim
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
just tf-check                                                    # terraform fmt, validate, tflint (no AWS account)
just tf-plan && just tf-apply                                    # by hand, after `aws login` (creates resources)
just test-aws                                                    # DynamoDB + SQS contracts against real AWS, by hand
just cross                                                       # build + vet for windows, linux, darwin (in just check)
go test ./internal/task -run='^$' -fuzz=FuzzDecode -fuzztime=30s # fuzz the event decoder
go test ./internal/task -run='^$' -bench=Replay -benchmem        # replay benchmark
```

## Roadmap

Ideas, not promises:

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
