# 11. The AWS data plane: DynamoDB event store, SQS queue, Terraform

Date: 2026-12-12. Status: accepted.

## Context

"The same code runs locally and on AWS" (ADR 0006). The event store and the queue
are ports with contract suites (ADR 0002, ADR 0008); each gets its AWS adapter. The rules: Terraform
only, `us-east-1`, tag `project=agentrelay`, nothing that costs money while idle, `apply` only by
a person. CI has no AWS credentials, so no test in the gate touches AWS.

## Decision

- **Dependencies**: the AWS SDK for Go v2 (`aws-sdk-go-v2/config`, `service/dynamodb`,
  `service/sqs`), AWS's own client: request signing, the credential chain (`aws login`, profiles,
  roles), retries and the services' types. Nothing smaller does this.
- **`internal/eventstore/dynamodb`**: one item per event, key `(stream, version)`. An append is
  one `TransactWriteItems`: a `ConditionCheck` that `(stream, expected)` exists (when
  `expected > 0`) and a `Put` with `attribute_not_exists` per new version. Both conditions
  together say "the stream is exactly at `expected`", and the transaction writes all events or
  none. A `ConditionalCheckFailed` reason is `ErrConflict`. A `TransactionConflict` (another
  transaction held the item) wrote nothing, so the append runs again, at most 5 times, with a
  short jittered pause and a fresh request (the SDK writes its idempotency token into the input,
  so a reused input would reuse the token); still busy after that is `ErrConflict`. The SDK's own `ClientRequestToken` keeps its network retries from
  writing twice. At most 99 events per append (100 actions per transaction). `Load` is a
  strongly consistent `Query`; `Streams` is a `Scan` for version 1, read once at start-up.
  `Prefix` lets tests share one table; the relay uses `tasks/`, so contract-test leftovers are
  never listed or resumed. An item over 400 KB is refused before sending with the new
  `eventstore.ErrTooLarge`; the relay then records that tool call as failed ("result too large
  to store") instead of retrying a run that can never be written.
- **`internal/queue/sqs`**: a standard queue. `Claim` long-polls 20 s at a time with a context
  that `Close` cancels; `Attempt` is SQS's `ApproximateReceiveCount`, so it survives restarts;
  `Done` is `DeleteMessage`; `Retry` is `ChangeMessageVisibility` (5 s in `main`). The adapter
  remembers the receipt handles it gave out, so `Done` twice is an error as the contract says
  (SQS itself accepts it silently).
- **Run modes by configuration**, not by a flag: `AGENTRELAY_DYNAMODB_TABLE` and
  `AGENTRELAY_SQS_QUEUE_URL` switch the adapters; region and credentials come from the SDK's
  chain. Without them nothing loads AWS at all.
- **Tests**: the contracts run offline in the gate on in-package fakes of DynamoDB and SQS. The
  fakes refuse requests they do not expect, so a change in what the adapter sends fails there
  instead of testing something else. The same contracts against real AWS are behind
  `//go:build aws` and run by hand (`just test-aws`), after `apply`.
- **Terraform** (`infra/terraform`): an on-demand table (no provisioned capacity, AWS-owned
  encryption key, no point-in-time recovery: both are billed); the task queue with long polling,
  SSE, visibility timeout = task timeout (300 s) + 60 s, and a redrive to a dead-letter queue
  after 5 receives; a redrive-allow policy so only this queue feeds the DLQ; one IAM policy with
  the eight actions the adapters send, on the two ARNs, nothing else; an optional monthly budget
  (budgets are free) that sends an email. The provider pins `~> 6.75`, the lock file has hashes
  for macOS and Linux. `just tf-check` (fmt, validate, tflint) needs no account; `just tf-plan`
  and `just tf-apply` are run by hand.
- **State stays local** (gitignored) for now. An S3 backend is a second
  bootstrap stack for one person on one laptop. It is worth it once CI applies through OIDC and
  the state has to be shared.

## Consequences

- An SQS message is delivered at least once. A duplicate costs a `Load`: a finished task's run is
  a no-op (ADR 0008). On SQS the messages outlive the process, so `ResumeOpen` at start may add a
  duplicate for an open task; harmless for the same reason.
- The worker gives up after 3 failed runs and deletes the message; the task stays open and the
  next start queues it again (`ResumeOpen`). The DLQ catches what never reaches `Done` or
  `Retry`: a process that dies mid-run, five times. A long poll cancelled by shutdown may already
  hold a message; it comes back after the visibility timeout.
- The visibility timeout must stay above the longest task. Nothing checks it at start-up: a
  longer `AGENTRELAY_TASK_TIMEOUT` or tool timeout needs a larger `task_timeout_seconds` in
  Terraform, or a heartbeat that extends visibility (not built). Otherwise a second worker runs
  the task again (the journal stays correct; the work is paid twice).
- The budget filters on the `project` cost-allocation tag, which AWS uses only once it is
  activated in Billing (it shows there up to 24 h after the first tagged resource). Until then
  the budget reads $0.
- `Streams` scans the whole table. Fine for a demo; an index of open tasks replaces it when it
  gets slow.
- An event over DynamoDB's 400 KB item limit is `ErrTooLarge`; nothing partial is written. A
  `run_code` result (output capped at 64 KiB per stream) fits; a long `solve` result or a
  submit of many big calls may not: the call fails, or the submit returns an error.
- The by-hand tests run as the operator's own identity; the policy is attached to the worker
  Lambda's role (ADR 0012).
