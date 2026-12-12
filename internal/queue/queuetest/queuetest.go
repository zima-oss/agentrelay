// Package queuetest is the contract every queue adapter passes.
package queuetest

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/zima-oss/agentrelay/internal/queue"
)

// Run checks the queue.Queue contract. open must return a new, empty queue.
// No case waits for time to pass: blocking is checked with goroutines and
// channels, never with sleeps.
func Run(t *testing.T, open func(t *testing.T) queue.Queue) {
	t.Helper()
	ctx := context.Background()

	t.Run("enqueue, claim, done", func(t *testing.T) {
		q := open(t)
		defer q.Close()
		if err := q.Enqueue(ctx, "t1"); err != nil {
			t.Fatal(err)
		}
		msg, err := q.Claim(ctx)
		if err != nil || msg.TaskID != "t1" || msg.Attempt != 1 || msg.ID == "" {
			t.Fatalf("Claim = %+v, %v", msg, err)
		}
		if err := q.Done(ctx, msg); err != nil {
			t.Fatal(err)
		}
		if err := q.Done(ctx, msg); err == nil {
			t.Error("Done twice must fail")
		}
	})

	t.Run("retry redelivers with the next attempt", func(t *testing.T) {
		q := open(t)
		defer q.Close()
		if err := q.Enqueue(ctx, "t1"); err != nil {
			t.Fatal(err)
		}
		first, _ := q.Claim(ctx)
		if err := q.Retry(ctx, first); err != nil {
			t.Fatal(err)
		}
		second, err := q.Claim(ctx)
		if err != nil || second.TaskID != "t1" || second.Attempt != 2 {
			t.Fatalf("after Retry Claim = %+v, %v", second, err)
		}
	})

	t.Run("a claimed message goes to one claimer", func(t *testing.T) {
		q := open(t)
		defer q.Close()
		const n = 20
		for range n {
			if err := q.Enqueue(ctx, "t"); err != nil {
				t.Fatal(err)
			}
		}
		var mu sync.Mutex
		seen := map[string]bool{}
		var wg sync.WaitGroup
		for range n {
			wg.Go(func() {
				msg, err := q.Claim(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				if seen[msg.ID] {
					t.Errorf("message %s claimed twice", msg.ID)
				}
				seen[msg.ID] = true
			})
		}
		wg.Wait()
		if len(seen) != n {
			t.Errorf("claimed %d distinct messages, want %d", len(seen), n)
		}
	})

	t.Run("claim waits for an enqueue", func(t *testing.T) {
		q := open(t)
		defer q.Close()
		got := make(chan queue.Message, 1)
		go func() {
			msg, err := q.Claim(ctx)
			if err != nil {
				t.Error(err)
			}
			got <- msg
		}()
		// Whether Claim is already blocked or not yet called, it must get it.
		if err := q.Enqueue(ctx, "late"); err != nil {
			t.Fatal(err)
		}
		if msg := <-got; msg.TaskID != "late" {
			t.Errorf("got %+v", msg)
		}
	})

	t.Run("claim returns when ctx ends", func(t *testing.T) {
		q := open(t)
		defer q.Close()
		cctx, cancel := context.WithCancel(ctx)
		errs := make(chan error, 1)
		go func() {
			_, err := q.Claim(cctx)
			errs <- err
		}()
		cancel()
		if err := <-errs; !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
	})

	t.Run("close wakes claimers and refuses enqueues", func(t *testing.T) {
		q := open(t)
		errs := make(chan error, 1)
		go func() {
			_, err := q.Claim(ctx)
			errs <- err
		}()
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-errs; !errors.Is(err, queue.ErrClosed) {
			t.Errorf("Claim err = %v, want ErrClosed", err)
		}
		if err := q.Enqueue(ctx, "x"); !errors.Is(err, queue.ErrClosed) {
			t.Errorf("Enqueue err = %v, want ErrClosed", err)
		}
		if err := q.Close(); err != nil {
			t.Errorf("second Close = %v", err)
		}
	})
}
