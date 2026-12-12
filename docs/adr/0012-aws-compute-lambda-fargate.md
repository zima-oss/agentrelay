# 12. AWS compute: the same binary on Lambda, run_code on Fargate

Date: 2026-12-12. Status: accepted.

## Context

"The same code runs locally and on AWS" (ADR 0006). The data plane is there (ADR
0011). Now the service itself has to run on AWS, within the constraints of ADR 0006: MCP
on Lambda behind a Function URL; the sandbox as Fargate `RunTask`, with no NAT, no ALB and no
long-running service; the API key in Secrets Manager; traces to X-Ray over OTLP; least-privilege
roles; S3 remote state only if needed. Applying the Terraform is a separate, manual step, and the
cost at idle stays near zero.

## Decision

- **One binary, three run modes**, chosen by `AGENTRELAY_MODE`: `local` (the server as before),
  `lambda-http` and `lambda-worker`. `main` builds the same relay, tools and handler in every
  mode; only the last step differs (`http.Server` / `lambda.Start`). New dependency
  `github.com/aws/aws-lambda-go`: the Lambda runtime client and the event types. Package
  `internal/awslambda` turns a Function URL event into an `http.Request` for the same handler
  and back, and runs one task per SQS record with `ReportBatchItemFailures`.
- **Two functions** (`provided.al2023`, arm64, 256 MB, outside any VPC, so no NAT):
  - `http`, behind a Function URL, auth `NONE`, `BUFFERED`. MCP is already stateless with JSON
    answers (ADR 0005), so it fits a buffered request/response. It submits tasks and waits for
    them by reading the store, which works across functions. It runs no worker and no `ResumeOpen`.
  - `worker`, fed by an SQS event source mapping: batch 1, at most 2 at once. Its timeout (task
    timeout + 30 s = 330 s) stays below the queue's visibility timeout (360 s), as Lambda requires.
- **Auth**: Claude Code cannot sign SigV4, so the URL takes no IAM auth. The app checks a bearer
  token (`httpserver.Bearer`, constant-time compare) on every route but `/healthz`;
  `lambda-http` refuses to start without one of at least 16 characters. The Host guard accepts
  `*.lambda-url.us-east-1.on.aws` (a new `*.domain` form), because the URL's host is unknown until
  the function exists. Putting the URL into the function's own environment would be a cycle.
- **Secrets Manager**: one secret, a JSON object `{"anthropic_api_key", "auth_token"}`, read once
  per cold start (`internal/secrets`, which refuses unknown fields and never quotes the value in an
  error). Terraform makes it empty; the operator puts the value in with the CLI, so it never enters
  the Terraform state. New dependency `service/secretsmanager`.
- **Traces to X-Ray** with no collector: `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` set to
  `https://xray.us-east-1.amazonaws.com/v1/traces`, every request signed with SigV4 (service
  `xray`) by `telemetry.SigV4`, a `RoundTripper` using the function role's credentials. The
  `x-aws-log-group` and `x-aws-log-stream` headers send the spans to our own log group
  (retention 7 days), so Transaction Search is not needed; turning it on is an optional manual step
  for the X-Ray console. Lambda freezes the process between events, so the spans are flushed at
  the end of every invocation (`Telemetry.Flush`). Lambda's own active tracing stays off: it
  would make a second trace beside ours. ADOT was the plan; a Lambda layer plus a collector config
  is more moving parts than one signed HTTP client.
- **The Fargate sandbox** (`internal/sandbox/ecs`), the second `sandbox.Runner` adapter.
  New dependencies `service/ecs` and `service/cloudwatchlogs`.
  - One `RunTask` per run, one task definition per language (0.25 vCPU, 0.5 GB, ARM64), polled
    with `DescribeTasks`, `StopTask` when the caller gives up. Output comes back through the
    `awslogs` driver and `GetLogEvents`.
  - Fargate has no stdin and merges stdout and stderr into one log stream. So the code goes in an
    environment override (`AGENTRELAY_CODE`), and a fixed wrapper (`sh -c`) runs the interpreter
    under `timeout -s KILL`. It prints each stream base64-encoded in tagged lines of 8000
    characters, then an exit-code line. The runner decodes them and caps each stream at 64 KiB.
  - ECS allows 8192 characters of overrides, so code on Fargate is capped at about 7 KB, counted
    as ECS counts it (JSON). Longer code is `ErrBadRequest`. Fargate's own failures (capacity, an
    image that will not pull, a stop without an exit code) are `ecs.ErrUnavailable`.
  - Isolation: an isolated VPC (no internet gateway, no NAT), one subnet, and a security group
    whose only egress is HTTPS to the VPC endpoints and the S3 prefix list. The S3 gateway
    endpoint (free) allows only ECR's layer bucket. There is no task role, so the code has no
    AWS credentials. User 65534 and all capabilities dropped.
  - The root file system stays writable: a Fargate bind volume for `/tmp` is owned by root,
    0755, so user 65534 could not write it. The image's own `/tmp` (1777) is used; as 65534 only
    the world-writable directories (`/tmp`, `/var/tmp`, `/dev/shm`) are writable.
  - The wrapper keeps the captured output in a private directory (`mktemp -d`), so code that
    writes files named `out` or `err` does not change its result. It ends with the exit code, the
    seconds the run took and each stream's byte count. The counts let the runner tell a complete
    output from one with a log line still on its way. The seconds tell a timeout (SIGKILL after
    the whole timeout) from the memory limit (SIGKILL earlier).
  - The images are the pinned Docker Hub digests, mirrored by hand into private ECR
    repositories with immutable tags (`just image-mirror`).
  - `run_code` waits 2 minutes instead of 30 s when the sandbox is `ecs`: a task takes tens of
    seconds to start.
- **The hourly cost is behind a switch.** The interface endpoints the task needs to pull images
  and write logs (`ecr.api`, `ecr.dkr`, `logs`) cost $0.01 an hour each in one AZ, about $22 a
  month together. They exist only while `sandbox_enabled = true` (default false). Without them
  everything but `run_code` works, and `run_code` fails with the image-pull reason.
- **Least-privilege roles**, one per function and one for ECS:
  - `http`: four DynamoDB actions, `sqs:SendMessage`, the secret, its own logs and the spans.
  - `worker`: the relay policy from ADR 0011; the four SQS actions the event source mapping needs;
    `ecs:RunTask` on the two task definition families; `DescribeTasks` and `StopTask` on our
    cluster's tasks; `iam:PassRole` on the execution role only to `ecs-tasks.amazonaws.com`;
    `logs:GetLogEvents` on the sandbox group; the secret, its logs and the spans.
  - The ECS execution role: ECR login, pulls from the two repositories, the sandbox log group.
  - The only `"*"` resources are the two actions IAM allows only on `"*"`
    (`xray:PutTraceSegments`, `ecr:GetAuthorizationToken`).
- **State stays local; no S3 backend.** One person applies from one machine, and no CI applies.
  An OIDC role for CI comes only if CI ever applies. A backend
  is one block when a second applier appears (`backend "s3"` with `use_lockfile = true`, plus a
  bucket made outside this stack).
- **Tests**: the adapters, auth, secret loading and signing run in the gate on fakes and
  `httptest`. The Fargate wrapper runs on the real pinned images under Docker (`-tags docker`,
  `just test-docker`). The sandbox contract on real Fargate is behind `-tags aws`
  (`just test-aws-sandbox`, by hand, after apply).

## Consequences

- Idle cost: the secret, $0.40 a month; ECR storage, about $0.01; log groups, near zero.
  Everything else is billed per use: Lambda per request and GB-second (256 MB arm64: about
  $0.0000033 a second), Fargate per run (one-minute minimum, about $0.0002 a run), SQS and
  DynamoDB per request, spans per GB ingested. The one hourly charge is the endpoints:
  **$0.03 an hour while `sandbox_enabled = true`**.
- A `run_code` on Fargate takes 30–60 s, most of it task start. Fine for a demo; a warm pool would
  be a standing service, which the rules exclude.
- The HTTP function is billed while it waits for a task (up to 2 min for `run_code`, 5 min 10 s
  for `solve`): about $0.001 for the longest wait.
- The Function URL is public; the token is the only lock. It sits in the secret and in the
  operator's Claude Code config. To rotate it, put a new value, then wait for or force new cold starts.
- Until the secret has a value, every cold start fails: the function cannot read it.
- The guard's wildcard accepts any Lambda URL host in the region. That costs nothing, because
  only our URL routes to this function. The guard protects against DNS rebinding in browsers,
  and a public host is not a rebinding target.
- The output read can miss the last lines if CloudWatch is slow to show them: the runner reads
  again up to ten times (2 s apart) and then reports `ErrUnavailable`.
- Weaker isolation than the docker adapter in two ways. DNS: security groups do not filter the
  VPC resolver, so code can look up any public name. No connection can follow, but the name
  itself can carry data out (the code holds no secrets). A Route 53 Resolver DNS Firewall
  allowing only `*.amazonaws.com` would close that, for a few cents a month; not built. And the
  root file system is writable in its world-writable directories, as above.
- `solve` on Fargate spends 30–60 s on each sandbox start. Three runs and the model's turns fit
  in the 5-minute task timeout, but not by much. A slow day ends as "task timed out" rather than
  an answer. Raising the timeout means raising the Lambda timeout and the queue's visibility
  timeout with it (`task_timeout_seconds`).
- `AGENTRELAY_SANDBOX=ecs` refuses a task timeout under 2 minutes (`config.MinECSTaskTimeout`).
  With a shorter one, every `run_code` would end before its code started.
- Not proven yet: nothing has run on AWS. The checks after an apply are the acceptance:
  Claude Code connects to the URL, a `run_code` runs on Fargate, and the trace shows up.
