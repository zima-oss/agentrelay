package sqs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// fakeSQS is one standard queue, without a clock: a received message stays
// invisible until it is deleted or its visibility is set to 0. Long polls
// block until a message is visible or their ctx ends. Real SQS is checked
// by the same contract in aws_test.go. Not modelled: visibility that runs
// out, duplicate deliveries, and real SQS's silent acceptance of some
// stale receipt handles.
type fakeSQS struct {
	mu      sync.Mutex
	next    int
	msgs    []*fakeMsg
	changed chan struct{} // closed and replaced on every change
	polls   int
}

type fakeMsg struct {
	id, body, handle string
	received         int
	visible          bool
}

func newFakeSQS() *fakeSQS { return &fakeSQS{changed: make(chan struct{})} }

func (f *fakeSQS) notifyLocked() {
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *fakeSQS) SendMessage(ctx context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next++
	f.msgs = append(f.msgs, &fakeMsg{id: strconv.Itoa(f.next), body: aws.ToString(in.MessageBody), visible: true})
	f.notifyLocked()
	return &sqs.SendMessageOutput{}, nil
}

func (f *fakeSQS) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	if in.WaitTimeSeconds != waitSeconds || in.MaxNumberOfMessages != 1 {
		return nil, fmt.Errorf("fake: unexpected receive %+v", in)
	}
	for {
		f.mu.Lock()
		f.polls++
		// Every other poll returns empty first, as a long poll that timed
		// out would: the adapter must poll again.
		if f.polls%2 == 1 {
			f.mu.Unlock()
			return &sqs.ReceiveMessageOutput{}, nil
		}
		for _, msg := range f.msgs {
			if msg.visible {
				msg.visible = false
				msg.received++
				msg.handle = fmt.Sprintf("%s-%d", msg.id, msg.received)
				f.mu.Unlock()
				return &sqs.ReceiveMessageOutput{Messages: []types.Message{{
					Body: aws.String(msg.body), ReceiptHandle: aws.String(msg.handle),
					Attributes: map[string]string{"ApproximateReceiveCount": strconv.Itoa(msg.received)},
				}}}, nil
			}
		}
		changed := f.changed
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("operation error SQS: ReceiveMessage, canceled: %w", ctx.Err())
		case <-changed:
		}
	}
}

func (f *fakeSQS) find(handle string) (*fakeMsg, int, error) {
	for i, msg := range f.msgs {
		if msg.handle == handle && !msg.visible {
			return msg, i, nil
		}
	}
	return nil, 0, errors.New("fake: ReceiptHandleIsInvalid")
}

func (f *fakeSQS) DeleteMessage(_ context.Context, in *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, i, err := f.find(aws.ToString(in.ReceiptHandle))
	if err != nil {
		return nil, err
	}
	f.msgs = append(f.msgs[:i], f.msgs[i+1:]...)
	return &sqs.DeleteMessageOutput{}, nil
}

func (f *fakeSQS) ChangeMessageVisibility(_ context.Context, in *sqs.ChangeMessageVisibilityInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	msg, _, err := f.find(aws.ToString(in.ReceiptHandle))
	if err != nil {
		return nil, err
	}
	if in.VisibilityTimeout == 0 {
		msg.visible = true
		f.notifyLocked()
	}
	return &sqs.ChangeMessageVisibilityOutput{}, nil
}
