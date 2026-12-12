# 2. Optimistic locking with an expected version

Date: 2026-12-11. Status: accepted.

## Context

Several writers may touch one task: parallel tool-call goroutines now, several
SQS workers later. Two writers that both read version 5 and both append "6"
would corrupt the history.

## Decision

`Store.Append(stream, expectedVersion, events...)` writes only if the stream is
at `expectedVersion`, otherwise returns `ErrConflict` and writes nothing.
Version 0 means "the stream must not exist". The in-process stores check under
a mutex; the DynamoDB store will use a conditional put on `PK=task#id, SK=seq`
with `attribute_not_exists(SK)`.

Inside one run, a `recorder` holds a mutex so the goroutines of one task append
one at a time, each with the version the previous append produced.

## Consequences

- No lock is held while a tool runs; conflicts are detected at write time.
- A conflict inside a run means another process owns the task. With one
  process that is a bug; with workers it becomes the signal to back off.
- The same contract test (`store_test.go`) runs against every implementation.
