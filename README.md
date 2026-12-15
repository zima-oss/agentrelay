# agentrelay

An experimental Go service exploring durable tool execution for AI agents: tool calls run as
event-sourced tasks that survive restarts, untrusted code runs in a throwaway sandbox, and the
same binary runs on a laptop and on AWS.

An agent (Claude Code, or anything that speaks MCP or HTTP) submits a task: a batch of tool calls.
agentrelay records every step as an event, runs the calls in parallel, and can rebuild the task
from its events at any time: after a restart, after a crash in the middle of a run, or on another
machine. One of the tools, `run_code`, runs Python or Node code in a sandbox; another, `solve`,
lets Claude write that code and fix it until it runs. Every request is one trace.

## Why

Agent tool calls are usually fire-and-forget: if the process dies half-way, the work and its
history are gone, a retry may run a side effect twice, and nobody can say afterwards what
happened. agentrelay tries the opposite set of defaults on a small scale:

- **Durable.** A task is its event log. State is rebuilt from it, so a restart resumes the task
  instead of losing it.
- **Idempotent.** A client key maps to one task; a retried submit returns the same task.
- **Contained.** Code an agent wrote runs in a fresh container with no network, no
  credentials and hard limits.
- **Observable.** One trace per request, from the MCP call to the sandbox run, locally in Jaeger
  and on AWS in X-Ray.
- **Portable.** Storage, queue, sandbox and model are ports with contract suites; the local
  adapters and the AWS adapters pass the same tests.

## Architecture

```
agent ──MCP (Streamable HTTP)──┐
                               ├─> relay ──queue──> worker ──> tools (sha256, text_stats, sleep, fail, run_code, solve)
client ──HTTP /v1/tasks────────┘     │                          └─> sandbox: Docker locally, Fargate on AWS
                                     └──append──> event store (JSONL file or DynamoDB; queue in-process or SQS)
```

| | Locally | On AWS |
|---|---|---|
| Entry point | HTTP server on `127.0.0.1:8080` | Lambda behind a Function URL, bearer token |
| Event store | JSONL file (`data/events.jsonl`) | DynamoDB, on demand |
| Queue and workers | in-process, goroutines | SQS, a worker Lambda |
| Sandbox | Docker | one Fargate task per run, no internet route |
| Traces | OTLP to Jaeger | OTLP signed with SigV4 to X-Ray |
| Secrets | environment | one Secrets Manager secret |

## Quick start (local)

Download the archive for your system from the
[releases](https://github.com/zima-oss/agentrelay/releases) (Linux, macOS and Windows on amd64
and arm64), or build it with Go 1.27+:

```bash
go install github.com/zima-oss/agentrelay/cmd/agentrelay@latest
agentrelay
```

The macOS binaries are not signed: if macOS refuses to start one, run
`xattr -d com.apple.quarantine ./agentrelay` once, or use `go install`. From a checkout,
`go run ./cmd/agentrelay` does the same. `run_code` also needs Docker (Docker Desktop on macOS
and Windows, Docker Engine on Linux) and the two pinned images, pulled once with
`just sandbox-pull` (or `docker pull` of the two digests in `internal/sandbox/docker/docker.go`).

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
curl -s 'localhost:8080/v1/tasks?limit=5'
```

## With Claude Code (MCP)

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
| `list_tasks` | tasks newest first; optional `status` filter and cursor pagination |
| `run_code` | run one Python or Node snippet in the sandbox; recorded as a one-call task |
| `solve` | a task in plain words: Claude writes the code and runs it (needs `ANTHROPIC_API_KEY`) |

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
Without an endpoint tracing is off.

### The sandbox

`run_code` starts a fresh container per run (`internal/sandbox/docker`): no network, read-only
root file system with a 16 MB `/tmp`, user `nobody`, no capabilities, 256 MB memory, one CPU,
64 processes, 1–20 s timeout (default 10), 64 KiB of output per stream. Images are pinned by
digest: `python:3.14-alpine` and `node:24-alpine`. A non-zero exit code or a timeout is the
code's result; the task fails only when the code could not run.

## On AWS

**Status: the Terraform validates (`just tf-check`) and every AWS adapter passes its contract
suite against offline fakes; the stack has not yet been applied to a real account.** The
by-hand suites (`just test-aws`, `just test-aws-sandbox`) are the acceptance check after an apply.

`infra/terraform` (us-east-1, every resource tagged `project=agentrelay`) makes two Lambda
functions from the same binary: `http` behind a public Function URL that wants a bearer token, and
`worker` fed by the SQS queue. Events go to an on-demand DynamoDB table; the API key and the token
live in one Secrets Manager secret; spans go to X-Ray's OTLP endpoint, signed with SigV4.
`run_code` runs as one Fargate task per run in a VPC with no internet route: the only ways out
are the VPC endpoints for ECR, CloudWatch Logs and the S3 bucket of the image layers, and the
task has no IAM role.

What it costs (us-east-1 list prices):

| What | Cost |
|---|---|
| Idle: the secret ($0.40) and the sandbox images in ECR (about $0.01) | about **$0.41 a month** |
| Lambda, DynamoDB on demand, SQS, the Function URL | free tier, then per request |
| The sandbox's interface endpoints, only while `sandbox_enabled = true` | **$0.03 an hour** (three endpoints at $0.01) |
| One `run_code` on Fargate (0.25 vCPU, 0.5 GB, ARM, about 30 s) | about $0.0002 |

The constraints the stack is built to (ADR 0006): Terraform only, one region, no NAT gateway, no
load balancer, no always-on container, logs kept 7 days, no long-lived access keys (`aws login`
for people, IAM roles for the functions), and an optional monthly budget alert (`budget_email`).

After `aws login` with `AWS_PROFILE` set to your profile:

```bash
just tf-plan                      # builds the Lambda zip, plans; read the plan
just tf-apply

# The secret: your Claude API key and a fresh token (typed, not in shell history).
read -rs ANTHROPIC_API_KEY; TOKEN=$(openssl rand -hex 32); echo "token: $TOKEN"
aws secretsmanager put-secret-value \
  --secret-id "$(terraform -chdir=infra/terraform output -raw secret_arn)" \
  --secret-string "$(K="$ANTHROPIC_API_KEY" T="$TOKEN" python3 -c 'import json,os; print(json.dumps({"anthropic_api_key": os.environ["K"], "auth_token": os.environ["T"]}))')"

# Claude Code: the MCP endpoint with the token.
claude mcp add --transport http agentrelay-aws \
  "$(terraform -chdir=infra/terraform output -raw function_url)mcp" \
  --header "Authorization: Bearer $TOKEN"

# run_code on Fargate: endpoints on ($0.03/h from here), images in, contract, endpoints off.
just tf-plan -var sandbox_enabled=true && just tf-apply
just image-mirror
just test-aws-sandbox
just tf-plan && just tf-apply     # sandbox_enabled back to false
```

The design and its limits: [ADR 0011](docs/adr/0011-aws-data-plane-dynamodb-sqs.md) and
[ADR 0012](docs/adr/0012-aws-compute-lambda-fargate.md).

## HTTP API

| Method and path | Result |
|---|---|
| `POST /v1/tasks` | `202` new task, queued (poll its `Location`), `200` same `Idempotency-Key` seen before, `400` bad request, `422` key reused with a different body |
| `GET /v1/tasks` | `{"tasks":[...],"next_cursor":"..."}`, newest first; `limit` (default 20, max 100), `cursor` (the previous page's `next_cursor`), optional `status` filter |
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

## Design notes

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

Each decision, with what it costs, is an ADR in [docs/adr](docs/adr): event sourcing (0001),
optimistic locking (0002), idempotency (0003), the JSONL store (0004), stateless MCP (0005),
scope and constraints (0006), the Docker sandbox (0007), the queue port (0008), traces (0009),
the LLM port and agent loop (0010), DynamoDB and SQS (0011), Lambda and Fargate (0012),
releases (0013).

## Status and limitations

agentrelay is an experiment, not a product. What is and is not proven:

- Locally, everything above runs and is covered by tests: the contract suites, restart and
  resume tests, a fuzzed event decoder, a replay benchmark, and an end-to-end test against Docker
  (`just test-docker`).
- The AWS adapters (DynamoDB, SQS, Fargate, Secrets Manager, SigV4 export, the Lambda handlers)
  pass their suites on fakes; the real-AWS suites run by hand and have not been run yet.
- The Claude API adapter is tested against a fake HTTPS server; `just test-anthropic` runs it
  against the real API by hand and has not been run yet.
- A task resumed after a crash runs an interrupted tool call again: tools must tolerate being
  run twice. The agent loop does not journal each model turn, so a resumed `solve` pays for its
  model calls again.
- One tenant: a single bearer token, no per-client quotas.
- Containers, not microVMs: the sandbox relies on Docker's or Fargate's isolation.

## Development

CI's required check `gate` runs on every pull request and every commit on `main`: gofmt,
`go mod tidy`, vet, golangci-lint, builds for six platforms, `go test -race`, govulncheck, gosec
and a 20 s fuzz. The scopes are declared in `jackstay.json` and run with
[jackstay](https://github.com/zima-oss/jackstay) (`jst test gate`); each scope is a `just`
recipe, so they also run without it. GitHub Actions are GitHub-owned and pinned to commit SHAs.

A release is an annotated `v*` tag on `main`: `.github/workflows/release.yml` checks the tag and
the gate, builds the archives with GoReleaser, attests them
(`gh attestation verify <archive> -R zima-oss/agentrelay`) and publishes them with the notes from
`CHANGELOG.md`.

```bash
jst test gate                                                    # what CI runs
just test                                                        # the tests alone
just check                                                       # gofmt, tidy, vet, golangci-lint
just security                                                    # govulncheck, gosec
just test-docker                                                 # sandbox contract + e2e against Docker
just tf-check                                                    # terraform fmt, validate, tflint (no AWS account)
just test-aws                                                    # DynamoDB + SQS contracts against real AWS, by hand
just cross                                                       # build + vet for windows, linux, darwin (in just check)
go test ./internal/task -run='^$' -fuzz=FuzzDecode -fuzztime=30s # fuzz the event decoder
go test ./internal/task -run='^$' -bench=Replay -benchmem        # replay benchmark
just release-snapshot                                            # every release archive into dist/, nothing published
just publish-check                                               # gitleaks over the whole history
```

The code was written with AI assistance (Claude Code) under the rules in
[AGENTS.md](AGENTS.md): every change passes the gate, every fix comes with the test that failed
without it, and design decisions are recorded as ADRs.

## Roadmap

Ideas, not promises:

- A PostgreSQL event store.
- An A2A server over the same task model.
- Docker Compose with emulators (DynamoDB Local, an SQS emulator) for the AWS adapters.
- A local model server (for example Ollama) and Amazon Bedrock as LLM adapters.
- microVM sandboxes (Firecracker, gVisor) instead of plain containers.
- An eval harness for `solve` in CI; a load test and the cost per 1000 tasks.

## License

MIT. The release archives carry the license files of the third-party modules compiled in, under
`licenses/`.
