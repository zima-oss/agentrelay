# 4. A JSON Lines file as the local event store

Date: 2026-12-11. Status: accepted (local runs; DynamoDB on AWS, ADR 0011).

## Context

Tasks must survive a restart without any external database, so the project
runs locally with `go run` and nothing else.

## Decision

`eventstore.File` appends one JSON record per line to a single file and keeps
an in-memory index. On open it replays the file; a torn last line (crash during
a write) is cut off; a broken line in the middle is an error, because guessing
would hide corruption. Each append is one `write` plus `fsync`; memory is
updated only after the write succeeds; a failed write is truncated away.

## Consequences

- One process per file. Two processes on the same file would corrupt it.
- A multi-event batch is not atomic on disk (a crash can keep a prefix). The
  relay appends one event per call, so this does not matter yet; DynamoDB
  `TransactWriteItems` covers real batches.
- The whole history is in memory. Fine for a demo; not for production.
