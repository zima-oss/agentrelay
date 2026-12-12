# 1. Tasks are event-sourced

Date: 2026-12-11. Status: accepted.

## Context

A task runs several tool calls that can take seconds to minutes, on a process
that may die in the middle. We need to know, after any crash, which calls
finished, with what output, and what is left. Clients also want the full
history for debugging ("why did this call run twice?").

## Decision

A task is a stream of immutable events: `TaskCreated`, `ToolCallStarted`,
`ToolCallFinished`, `TaskCompleted`, `TaskFailed`. The current state is never
stored; `task.Replay` folds the events into a `Task` on every read. The domain
package (`internal/task`) has no I/O: it validates requests, applies events and
decides the closing event.

## Consequences

- Resume is free: the calls without `ToolCallFinished` are exactly the work left.
- The audit trail is the data, not a side log that can drift.
- Every read costs a replay. A task has at most 32 calls (≤ 66 events), and
  `BenchmarkReplay` shows ~1.2 µs for 32 calls, so no snapshots are needed.
- Event names and JSON fields are a stored contract. Changing them needs
  versioning (upcasting old events on read), not a rename.
- Listing tasks by status needs a projection (for example DynamoDB Streams → a
  read table), because the event store can only load one stream by id.
