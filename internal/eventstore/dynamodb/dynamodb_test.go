package dynamodb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/eventstore/eventstoretest"
)

func open(t *testing.T, client API, prefix string) *Store {
	t.Helper()
	store, err := New(Options{Client: client, Table: "events", Prefix: prefix, Pause: noPause})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// The contract, offline, on the fake table: two stores share one table
// under different prefixes, so each subtest still starts empty.
func TestContractOnFake(t *testing.T) {
	shared := newFakeTable()
	eventstoretest.Run(t, func(t *testing.T) eventstore.Store { return open(t, shared, t.Name()+"/") })
}

func TestContractOnFakeWithoutPrefix(t *testing.T) {
	eventstoretest.Run(t, func(t *testing.T) eventstore.Store { return open(t, newFakeTable(), "") })
}

// What one append sends: a check that the writer's version exists, then a
// conditional put per event, in one transaction.
func TestAppendRequest(t *testing.T) {
	table := newFakeTable()
	store := open(t, table, "p/")
	ctx := context.Background()
	if _, err := store.Append(ctx, "s", 0, eventstore.Event{Type: "A", Data: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	version, err := store.Append(ctx, "s", 1, eventstore.Event{Type: "B"}, eventstore.Event{Type: "C"})
	if err != nil || version != 3 {
		t.Fatalf("Append = %d, %v", version, err)
	}
	first := table.calls[0].(*dynamodb.TransactWriteItemsInput).TransactItems
	if len(first) != 1 || first[0].Put == nil {
		t.Fatalf("the first append must be one put, no check: %+v", first)
	}
	second := table.calls[1].(*dynamodb.TransactWriteItemsInput).TransactItems
	if len(second) != 3 || second[0].ConditionCheck == nil || second[1].Put == nil || second[2].Put == nil {
		t.Fatalf("want check + 2 puts: %+v", second)
	}
	if stream, version := keyOf(second[0].ConditionCheck.Key); stream != "p/s" || version != 1 {
		t.Errorf("check on %s@%d, want p/s@1", stream, version)
	}
	if stream, version := keyOf(second[2].Put.Item); stream != "p/s" || version != 3 {
		t.Errorf("last put %s@%d, want p/s@3", stream, version)
	}
	if data := second[1].Put.Item[attrData].(*types.AttributeValueMemberS).Value; data != "null" {
		t.Errorf("an event without data is stored as %q, want null", data)
	}
}

// A failed condition is a conflict, and so is an item another transaction
// kept busy on every attempt. A throttle is an error the caller should not
// treat as "someone else wrote first".
func TestCancelReasons(t *testing.T) {
	for code, conflict := range map[string]bool{"ConditionalCheckFailed": true, "TransactionConflict": true, "ThrottlingError": false} {
		t.Run(code, func(t *testing.T) {
			store := open(t, &cancelling{fakeTable: newFakeTable(), code: code}, "")
			_, err := store.Append(context.Background(), "s", 0, eventstore.Event{Type: "A"})
			if errors.Is(err, eventstore.ErrConflict) != conflict {
				t.Fatalf("err %v, conflict want %v", err, conflict)
			}
		})
	}
}

func noPause(context.Context, int) error { return nil }

// cancelling cancels the first `times` transactions (every one, if times
// is 0) with the given reason, then passes the rest to the fake table.
type cancelling struct {
	*fakeTable
	code  string
	times int
	calls int
}

func (c *cancelling) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	c.calls++
	if c.times == 0 || c.calls <= c.times {
		return nil, &types.TransactionCanceledException{CancellationReasons: []types.CancellationReason{{Code: aws.String("None")}, {Code: aws.String(c.code)}}}
	}
	return c.fakeTable.TransactWriteItems(ctx, in, opts...)
}

// A TransactionConflict means another transaction held the item; nothing
// was written, so the append runs again. Here it then succeeds.
func TestTransactionConflictIsRetried(t *testing.T) {
	client := &cancelling{fakeTable: newFakeTable(), code: "TransactionConflict", times: 2}
	version, err := open(t, client, "").Append(context.Background(), "s", 0, eventstore.Event{Type: "A"})
	if err != nil || version != 1 || client.calls != 3 {
		t.Fatalf("Append = %d, %v after %d calls; want 1, nil after 3", version, err, client.calls)
	}
}

// Retries are bounded and end in a conflict; a cancelled ctx stops them.
func TestTransactionConflictGivesUp(t *testing.T) {
	client := &cancelling{fakeTable: newFakeTable(), code: "TransactionConflict"}
	if _, err := open(t, client, "").Append(context.Background(), "s", 0, eventstore.Event{Type: "A"}); !errors.Is(err, eventstore.ErrConflict) || client.calls != transactAttempts {
		t.Fatalf("err %v after %d calls, want ErrConflict after %d", err, client.calls, transactAttempts)
	}
	// The pause between runs ends with ctx: a cancelled append stops
	// retrying instead of finishing its back-off.
	ctx, cancel := context.WithCancel(context.Background())
	stopping := func(context.Context, int) error { cancel(); return ctx.Err() }
	store, _ := New(Options{Client: &cancelling{fakeTable: newFakeTable(), code: "TransactionConflict"}, Table: "events", Pause: stopping})
	if _, err := store.Append(ctx, "s", 0, eventstore.Event{Type: "A"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v, want context.Canceled", err)
	}
	// And the default back-off itself returns at once on a done ctx.
	if err := backoff(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("backoff = %v, want context.Canceled", err)
	}
}

func TestTooManyEvents(t *testing.T) {
	events := make([]eventstore.Event, MaxEventsPerAppend+1)
	for i := range events {
		events[i] = eventstore.Event{Type: "A"}
	}
	if _, err := open(t, newFakeTable(), "").Append(context.Background(), "s", 0, events...); err == nil {
		t.Fatal("an append over the transaction limit must fail before any request")
	}
}

// Every run of the retry loop sends a fresh input, so the SDK's token is
// new each time and DynamoDB runs the transaction again.
func TestRetryUsesAFreshInput(t *testing.T) {
	client := &recordingInputs{cancelling: cancelling{fakeTable: newFakeTable(), code: "TransactionConflict", times: 1}}
	if _, err := open(t, client, "").Append(context.Background(), "s", 0, eventstore.Event{Type: "A"}); err != nil {
		t.Fatal(err)
	}
	if len(client.inputs) != 2 || client.inputs[0] == client.inputs[1] {
		t.Fatalf("inputs %p, want two distinct", client.inputs)
	}
}

type recordingInputs struct {
	cancelling
	inputs []*dynamodb.TransactWriteItemsInput
}

func (r *recordingInputs) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	r.inputs = append(r.inputs, in)
	in.ClientRequestToken = aws.String("token") // what the SDK's middleware does
	return r.cancelling.TransactWriteItems(ctx, in, opts...)
}

// An event over DynamoDB's item limit is refused before any request.
func TestEventTooLarge(t *testing.T) {
	table := newFakeTable()
	big := eventstore.Event{Type: "A", Data: json.RawMessage(`"` + strings.Repeat("x", MaxItemBytes) + `"`)}
	if _, err := open(t, table, "").Append(context.Background(), "s", 0, big); !errors.Is(err, eventstore.ErrTooLarge) {
		t.Fatalf("err %v, want ErrTooLarge", err)
	}
	if len(table.calls) != 0 {
		t.Errorf("%d requests sent, want none", len(table.calls))
	}
}
