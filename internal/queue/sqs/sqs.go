// Package sqs is the queue.Queue adapter on Amazon SQS (a standard queue).
//
//   - Enqueue is SendMessage with the task id as the body.
//   - Claim long-polls ReceiveMessage (up to 20 s per call) until a message
//     arrives, ctx ends or the queue is closed. A received message stays
//     invisible to other consumers for the queue's visibility timeout,
//     which must be longer than the longest task (Terraform sets 6 min).
//   - Done is DeleteMessage. Retry sets the message's visibility to
//     RetryDelay, after which SQS delivers it again; its
//     ApproximateReceiveCount, our Attempt, grows by one.
//   - The worker gives up after its own attempt limit (3) and deletes the
//     message. A message that keeps coming back without Done or Retry (the
//     process died mid-run) goes to the dead-letter queue after 5 receives
//     (Terraform's redrive policy), where a person can look at it.
//   - A long poll cancelled by Close may already have taken a message: it
//     stays hidden for the visibility timeout, then comes back.
//
// SQS delivers at least once: the same task id may come twice. The queue
// port allows that (a finished task's Run is a no-op).
package sqs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/zima-oss/agentrelay/internal/queue"
)

// ErrNotClaimed is returned by Done and Retry for a message this queue did
// not hand out, or already finished.
var ErrNotClaimed = errors.New("queue: message not claimed here, or already done")

// waitSeconds is the long-poll wait of one ReceiveMessage, SQS's maximum.
const waitSeconds = 20

// API is the part of the SQS client the queue calls; *sqs.Client has it.
type API interface {
	SendMessage(ctx context.Context, in *sqs.SendMessageInput, opts ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
	ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, opts ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	ChangeMessageVisibility(ctx context.Context, in *sqs.ChangeMessageVisibilityInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error)
}

// Options configure a Queue.
type Options struct {
	Client   API    // required
	QueueURL string // required
	// RetryDelay is how long a retried message stays invisible, whole
	// seconds; 0 makes it available again at once. A retry follows a failed
	// run (the store was unreachable, say), so a pause gives it a chance.
	RetryDelay time.Duration
}

// Queue is a task queue on one SQS queue.
type Queue struct {
	client     API
	url        string
	retryDelay int32

	// closing is cancelled by Close; it wakes every long poll.
	closing context.Context
	close   context.CancelFunc

	mu sync.Mutex
	// claimed holds the receipt handles handed out and not yet finished.
	// SQS itself accepts a second DeleteMessage silently; the port says
	// Done twice is an error, and a stale handle is a bug worth seeing.
	claimed map[string]bool
}

// New returns a Queue. It makes no request.
func New(opts Options) (*Queue, error) {
	if opts.Client == nil || opts.QueueURL == "" {
		return nil, errors.New("sqs queue: Client and QueueURL are required")
	}
	if opts.RetryDelay < 0 || opts.RetryDelay > 12*time.Hour || opts.RetryDelay%time.Second != 0 {
		return nil, fmt.Errorf("sqs queue: RetryDelay %s: want whole seconds in 0..12h", opts.RetryDelay)
	}
	closing, cancel := context.WithCancel(context.Background())
	return &Queue{
		client: opts.Client, url: opts.QueueURL, retryDelay: int32(opts.RetryDelay / time.Second),
		closing: closing, close: cancel, claimed: map[string]bool{},
	}, nil
}

// Enqueue sends one message for the task.
func (q *Queue) Enqueue(ctx context.Context, taskID string) error {
	if q.closing.Err() != nil {
		return queue.ErrClosed
	}
	if _, err := q.client.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: &q.url, MessageBody: &taskID}); err != nil {
		return wrap(ctx, "send", err)
	}
	return nil
}

// Claim long-polls until a message arrives, ctx ends or Close is called.
func (q *Queue) Claim(ctx context.Context) (queue.Message, error) {
	// One context that ends with either ctx or Close.
	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(q.closing, cancel)
	defer stop()

	for {
		if q.closing.Err() != nil {
			return queue.Message{}, queue.ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return queue.Message{}, fmt.Errorf("queue: %w", err)
		}
		out, err := q.client.ReceiveMessage(pollCtx, &sqs.ReceiveMessageInput{
			QueueUrl:                    &q.url,
			MaxNumberOfMessages:         1,
			WaitTimeSeconds:             waitSeconds,
			MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameApproximateReceiveCount},
		})
		if err != nil {
			if q.closing.Err() != nil {
				return queue.Message{}, queue.ErrClosed
			}
			return queue.Message{}, wrap(ctx, "receive", err)
		}
		if len(out.Messages) == 0 {
			continue // the long poll ended empty; poll again
		}
		msg := out.Messages[0]
		attempt, err := strconv.Atoi(msg.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)])
		if err != nil || attempt < 1 {
			attempt = 1
		}
		handle := aws.ToString(msg.ReceiptHandle)
		q.mu.Lock()
		q.claimed[handle] = true
		q.mu.Unlock()
		return queue.Message{ID: handle, TaskID: aws.ToString(msg.Body), Attempt: attempt}, nil
	}
}

// Done deletes the message.
func (q *Queue) Done(ctx context.Context, msg queue.Message) error {
	if err := q.release(msg); err != nil {
		return err
	}
	if _, err := q.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: &q.url, ReceiptHandle: &msg.ID}); err != nil {
		return wrap(ctx, "delete", err)
	}
	return nil
}

// Retry makes the message visible again after RetryDelay.
func (q *Queue) Retry(ctx context.Context, msg queue.Message) error {
	if err := q.release(msg); err != nil {
		return err
	}
	_, err := q.client.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
		QueueUrl: &q.url, ReceiptHandle: &msg.ID, VisibilityTimeout: q.retryDelay,
	})
	if err != nil {
		return wrap(ctx, "retry", err)
	}
	return nil
}

func (q *Queue) release(msg queue.Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.claimed[msg.ID] {
		return fmt.Errorf("%w: task %s", ErrNotClaimed, msg.TaskID)
	}
	delete(q.claimed, msg.ID)
	return nil
}

// Close wakes every Claim with ErrClosed and refuses new messages. Messages
// already in SQS stay there for the next process.
func (q *Queue) Close() error {
	q.close()
	return nil
}

func wrap(ctx context.Context, action string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("queue: sqs %s: %w", action, errors.Join(ctxErr, err))
	}
	return fmt.Errorf("queue: sqs %s: %w", action, err)
}
