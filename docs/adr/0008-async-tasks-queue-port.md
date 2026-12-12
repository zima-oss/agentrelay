# 8. Async tasks: a queue port, workers, resume at start

Date: 2026-12-12. Status: accepted.

## Context

At first a task ran inside the request that submitted it. That ties a task's life to an
HTTP connection, cannot move to Lambda + SQS, and left one known gap: a task cut off by
a crash resumed only when someone submitted it again.

## Decision

- Submit records `TaskCreated` and enqueues the task id; it returns the pending task at once
  (HTTP `202`). A worker claims the id and calls `relay.Run`.
- Port `internal/queue`: `Enqueue`, `Claim` (blocks), `Done`, `Retry`, `Close`; one contract
  suite `queuetest.Run`. The message carries only the task id: the store is the truth, so a
  duplicate or late message costs one read (`Run` on a finished task does nothing). This is
  what makes SQS's at-least-once delivery safe without deduplication.
- Adapter `inproc`: slice + mutex, a closed channel as the wake-up broadcast. Its messages die
  with the process, and that is fine: `relay.ResumeOpen` re-enqueues every unfinished task at
  start-up, from the store's new `Streams` method.
- `internal/worker`: N loops; success → `Done`; failure → `Retry` up to `MaxAttempts`, then
  `Done` (the task stays open until the next start); interrupted by shutdown → neither.
  Workers stop claiming on shutdown and running tasks get the grace period.
- `relay.Wait` polls the store. Polling works across processes (a Lambda worker); an in-memory
  "done" channel would not. MCP `get_task` takes `wait_s`; `run_code` waits for its result,
  because an agent asking to run a snippet wants the output, not a task id.
- The event store moves to the same port layout: `eventstore` (interface), `memory`, `file`,
  `eventstoretest`. `memory.Index` is the unlocked map both adapters share.

## Consequences

- Submit appends then enqueues, two writes without a transaction. If Enqueue fails, the task is
  open and unqueued until a retried Submit or the next start. A transactional outbox would close
  the gap; the repair path is cheap enough for now.
- `Streams` reads the whole store at start; on DynamoDB it is a Scan. An index of open tasks
  replaces it when that gets slow.
- Clients poll (`get_task wait_s`, HTTP `GET`) instead of getting the result in the submit
  answer.
