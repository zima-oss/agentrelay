# 3. Idempotency keys map to task ids

Date: 2026-12-11. Status: accepted.

## Context

Agents retry. A retry after a timeout must not run the tool calls a second
time, and two retries racing each other must not create two tasks.

## Decision

With an `Idempotency-Key`, the task id is `task_` + 24 hex characters of
SHA-256("idempotency:" + key). Creating the task is appending `TaskCreated` at
expected version 0, so of N concurrent submits exactly one wins; the others get
`ErrConflict`, load the existing task, compare a hash of the normalized request
and either return the existing task (same request) or fail with 422 (different
request). Inside one process, `singleflight` makes concurrent runs of the same
task share one execution.

## Consequences

- No separate key table and no two-step "check then insert" race.
- Keys are global, not per client. With per-caller authentication the key should
  be scoped by caller: hash(caller + key).
- Keys never expire. A TTL needs a key table or a TTL on the first event.
- A retry of an unfinished task resumes it; calls interrupted mid-run run again
  (at-least-once), so tools must be idempotent or safe to repeat.
