package sqs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/zima-oss/agentrelay/internal/queue"
	"github.com/zima-oss/agentrelay/internal/queue/queuetest"
)

func open(t *testing.T, client API) *Queue {
	t.Helper()
	q, err := New(Options{Client: client, QueueURL: "https://sqs.us-east-1.amazonaws.com/123456789012/tasks"})
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func TestContractOnFake(t *testing.T) {
	queuetest.Run(t, func(t *testing.T) queue.Queue { return open(t, newFakeSQS()) })
}

// The attempt comes from SQS's receive count, so it survives a restart:
// a new process that receives the message again sees the count go on.
func TestAttemptIsTheReceiveCount(t *testing.T) {
	ctx := context.Background()
	fake := newFakeSQS()
	first := open(t, fake)
	if err := first.Enqueue(ctx, "t1"); err != nil {
		t.Fatal(err)
	}
	msg, err := first.Claim(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Retry(ctx, msg); err != nil {
		t.Fatal(err)
	}
	second := open(t, fake) // another process, same queue
	again, err := second.Claim(ctx)
	if err != nil || again.Attempt != 2 {
		t.Fatalf("Claim = %+v, %v; want attempt 2", again, err)
	}
	if err := first.Done(ctx, again); !errors.Is(err, ErrNotClaimed) {
		t.Errorf("Done of a message another process claimed: %v, want ErrNotClaimed", err)
	}
}

func TestBadOptions(t *testing.T) {
	if _, err := New(Options{QueueURL: "u"}); err == nil {
		t.Error("no client accepted")
	}
	if _, err := New(Options{Client: newFakeSQS()}); err == nil {
		t.Error("no URL accepted")
	}
	if _, err := New(Options{Client: newFakeSQS(), QueueURL: "u", RetryDelay: 1500 * time.Millisecond}); err == nil {
		t.Error("a delay SQS cannot express (1.5 s) accepted")
	}
}
