// Package inproc is a queue inside one process: a slice and a mutex.
//
// Messages live in memory, so a restart loses them. That is fine here
// because the task state does not: at start-up the relay re-enqueues every
// open task (relay.ResumeOpen). A claimed message is never redelivered on
// its own (SQS does that after its visibility timeout); a worker that dies
// mid-run dies with the whole process, and the restart covers it.
package inproc

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/zima-oss/agentrelay/internal/queue"
)

// Queue implements queue.Queue.
type Queue struct {
	mu       sync.Mutex
	ready    []queue.Message          // claimable, oldest first
	claimed  map[string]queue.Message // by Message.ID
	nextID   int
	closed   bool
	arrivals chan struct{} // closed and replaced on each Enqueue/Retry/Close: a broadcast
}

// New returns an empty queue.
func New() *Queue {
	return &Queue{claimed: make(map[string]queue.Message), arrivals: make(chan struct{})}
}

// Enqueue implements queue.Queue.
func (q *Queue) Enqueue(ctx context.Context, taskID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return queue.ErrClosed
	}
	q.nextID++
	q.pushLocked(queue.Message{ID: strconv.Itoa(q.nextID), TaskID: taskID, Attempt: 1})
	return nil
}

// pushLocked adds a ready message and wakes every waiting Claim. Closing a
// channel is Go's broadcast: every goroutine blocked on it wakes at once.
// The ones that find the slice empty again go back to waiting on the new one.
func (q *Queue) pushLocked(msg queue.Message) {
	q.ready = append(q.ready, msg)
	close(q.arrivals)
	q.arrivals = make(chan struct{})
}

// Claim implements queue.Queue.
func (q *Queue) Claim(ctx context.Context) (queue.Message, error) {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return queue.Message{}, queue.ErrClosed
		}
		if len(q.ready) > 0 {
			msg := q.ready[0]
			q.ready = q.ready[1:]
			q.claimed[msg.ID] = msg
			q.mu.Unlock()
			return msg, nil
		}
		// Take the channel while holding the lock: an Enqueue after Unlock
		// closes exactly this channel, so no wake-up is missed.
		wake := q.arrivals
		q.mu.Unlock()

		select {
		case <-wake:
		case <-ctx.Done():
			return queue.Message{}, ctx.Err()
		}
	}
}

// Done implements queue.Queue.
func (q *Queue) Done(_ context.Context, msg queue.Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.claimed[msg.ID]; !ok {
		return fmt.Errorf("queue: message %s is not claimed", msg.ID)
	}
	delete(q.claimed, msg.ID)
	return nil
}

// Retry implements queue.Queue.
func (q *Queue) Retry(_ context.Context, msg queue.Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	claimed, ok := q.claimed[msg.ID]
	if !ok {
		return fmt.Errorf("queue: message %s is not claimed", msg.ID)
	}
	delete(q.claimed, msg.ID)
	if q.closed {
		return queue.ErrClosed
	}
	claimed.Attempt++
	q.pushLocked(claimed)
	return nil
}

// Close implements queue.Queue.
func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.arrivals)
	}
	return nil
}
