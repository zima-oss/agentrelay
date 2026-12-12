// Package queue is the port for handing task ids from Submit to workers.
//
// A message says only "task X has work to do"; the task's state lives in
// the event store. So a message delivered twice, or after the task already
// finished, costs one extra Load and nothing else: the worker's Run is a
// no-op on a finished task. That makes at-least-once delivery (what SQS
// gives) safe without exactly-once tricks.
//
// Adapters: inproc (this process only) and sqs, both
// checked by queuetest.Run.
package queue

import (
	"context"
	"errors"
)

// ErrClosed is returned by Claim and Enqueue after Close.
var ErrClosed = errors.New("queue: closed")

// Message is one claimed piece of work.
type Message struct {
	// ID identifies this delivery for Done and Retry (an SQS receipt handle).
	ID string
	// TaskID is the task to run.
	TaskID string
	// Attempt is 1 on the first delivery and grows with each Retry.
	Attempt int
}

// Queue is the contract every adapter keeps. Safe for concurrent use.
type Queue interface {
	// Enqueue adds work for a task.
	Enqueue(ctx context.Context, taskID string) error
	// Claim blocks until a message is available, ctx ends (returns ctx's
	// error) or the queue is closed (ErrClosed). A claimed message is
	// invisible to other Claim calls until Done or Retry.
	Claim(ctx context.Context) (Message, error)
	// Done removes a claimed message for good.
	Done(ctx context.Context, msg Message) error
	// Retry makes a claimed message claimable again, with Attempt + 1.
	Retry(ctx context.Context, msg Message) error
	// Close wakes every blocked Claim with ErrClosed. Closing twice is allowed.
	Close() error
}
