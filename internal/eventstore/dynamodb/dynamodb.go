// Package dynamodb is the eventstore.Store adapter on Amazon DynamoDB.
//
// One item per event. The table's key is (stream, version): the partition
// key groups a stream, the sort key orders it. Optimistic locking is one
// TransactWriteItems call:
//
//   - a ConditionCheck that the item (stream, expected) exists, when
//     expected > 0: the stream has reached the version the writer saw;
//   - a Put of each new event with attribute_not_exists(stream): nobody has
//     written that version yet.
//
// Together they say "the stream's version is exactly expected", and the
// transaction writes all the events or none. A failed condition cancels the
// transaction; that becomes eventstore.ErrConflict.
//
// The table is made by Terraform (infra/terraform): on-demand capacity, no
// indexes. Prefix puts every stream of this store under a name prefix, so
// tests (and environments) can share one table without seeing each other.
package dynamodb

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/zima-oss/agentrelay/internal/eventstore"
)

// MaxItemBytes is DynamoDB's item size limit, 400 KB, counting attribute
// names and values. Append checks it before sending, so an event that is
// too large is eventstore.ErrTooLarge rather than a ValidationException.
const MaxItemBytes = 400 * 1024

// MaxEventsPerAppend is DynamoDB's limit of 100 actions per transaction,
// less the one ConditionCheck.
const MaxEventsPerAppend = 99

// Attribute names of an item.
const (
	attrStream     = "stream"
	attrVersion    = "version"
	attrType       = "type"
	attrData       = "data"
	attrRecordedAt = "recorded_at"
)

// API is the part of the DynamoDB client the store calls; *dynamodb.Client
// has it, and unit tests pass a fake.
type API interface {
	TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
	Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(ctx context.Context, in *dynamodb.ScanInput, opts ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
}

// Options configure a Store.
type Options struct {
	Client API    // required
	Table  string // required
	Prefix string // optional, prepended to every stream name
	Now    func() time.Time
	// Pause waits before an append runs again after a TransactionConflict;
	// the default backs off 25 ms, 50 ms, ... with jitter. Tests pass a
	// function that returns at once.
	Pause func(ctx context.Context, attempt int) error
}

// Store is an event store on one DynamoDB table.
type Store struct {
	client API
	table  string
	prefix string
	now    func() time.Time
	pause  func(ctx context.Context, attempt int) error

	mu     sync.RWMutex
	closed bool
}

// New returns a Store. It makes no request: a missing table shows on the
// first call.
func New(opts Options) (*Store, error) {
	if opts.Client == nil || opts.Table == "" {
		return nil, errors.New("dynamodb store: Client and Table are required")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Pause == nil {
		opts.Pause = backoff
	}
	return &Store{client: opts.Client, table: opts.Table, prefix: opts.Prefix, now: opts.Now, pause: opts.Pause}, nil
}

// Append writes events as versions expected+1..expected+n, or nothing.
func (s *Store) Append(ctx context.Context, stream string, expected int64, events ...eventstore.Event) (int64, error) {
	if err := s.usable(ctx); err != nil {
		return 0, err
	}
	switch {
	case stream == "":
		return 0, errors.New("eventstore: empty stream name")
	case len(events) == 0:
		return 0, errors.New("eventstore: append of zero events")
	case len(events) > MaxEventsPerAppend:
		return 0, fmt.Errorf("eventstore: %d events in one append, at most %d", len(events), MaxEventsPerAppend)
	case expected < 0:
		return 0, fmt.Errorf("eventstore: negative expected version %d", expected)
	}
	key := s.prefix + stream
	now := s.now().UTC().Format(time.RFC3339Nano)
	items := make([]types.TransactWriteItem, 0, len(events)+1)
	if expected > 0 {
		items = append(items, types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
			TableName:                &s.table,
			Key:                      itemKey(key, expected),
			ConditionExpression:      aws.String("attribute_exists(#s)"),
			ExpressionAttributeNames: map[string]string{"#s": attrStream},
		}})
	}
	for index, event := range events {
		if event.Type == "" {
			return 0, fmt.Errorf("eventstore: event %d has no type", index)
		}
		item := itemKey(key, expected+int64(index)+1)
		item[attrType] = &types.AttributeValueMemberS{Value: event.Type}
		data := string(event.Data)
		if data == "" {
			data = "null"
		}
		item[attrData] = &types.AttributeValueMemberS{Value: data}
		if size := itemSize(item); size > MaxItemBytes {
			return 0, fmt.Errorf("%w: %s event of %d bytes in stream %q, at most %d", eventstore.ErrTooLarge, event.Type, size, stream, MaxItemBytes)
		}
		item[attrRecordedAt] = &types.AttributeValueMemberS{Value: now}
		items = append(items, types.TransactWriteItem{Put: &types.Put{
			TableName:                &s.table,
			Item:                     item,
			ConditionExpression:      aws.String("attribute_not_exists(#s)"),
			ExpressionAttributeNames: map[string]string{"#s": attrStream},
		}})
	}
	// The SDK gives each call a ClientRequestToken, kept across its own
	// retries: if a commit's response is lost, the retry reports success
	// instead of failing on the item it wrote.
	for attempt := 1; ; attempt++ {
		// A fresh input each run: the SDK writes its token into the input,
		// and a reused token could make DynamoDB answer with the first run's
		// cancellation instead of running the transaction again.
		_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
		if err == nil {
			return expected + int64(len(events)), nil
		}
		var canceled *types.TransactionCanceledException
		if errors.As(err, &canceled) {
			switch {
			case hasReason(canceled, "ConditionalCheckFailed"):
				return 0, fmt.Errorf("%w: stream %q is not at version %d", eventstore.ErrConflict, stream, expected)
			case hasReason(canceled, "TransactionConflict") && attempt >= transactAttempts:
				// Another writer kept the item busy every time: for the
				// caller that is a conflict, reload and decide again.
				return 0, fmt.Errorf("%w: stream %q stayed busy after %d attempts", eventstore.ErrConflict, stream, attempt)
			case hasReason(canceled, "TransactionConflict"):
				// Another transaction held one of the items while ours ran.
				// Nothing was written; run again and let the conditions
				// decide who wrote first.
				if err := s.pause(ctx, attempt); err != nil {
					return 0, wrap(ctx, "append", err)
				}
				continue
			}
		}
		return 0, wrap(ctx, "append", err)
	}
}

// transactAttempts bounds the runs of one append that keep meeting another
// transaction on the same items.
const transactAttempts = 5

// hasReason reports whether a cancelled transaction names this reason code
// for any of its actions ("None" for the actions that were fine).
func hasReason(canceled *types.TransactionCanceledException, code string) bool {
	for _, reason := range canceled.CancellationReasons {
		if aws.ToString(reason.Code) == code {
			return true
		}
	}
	return false
}

// Load reads a stream with a strongly consistent Query, page by page.
func (s *Store) Load(ctx context.Context, stream string) ([]eventstore.Record, error) {
	if err := s.usable(ctx); err != nil {
		return nil, err
	}
	query := &dynamodb.QueryInput{
		TableName:                 &s.table,
		KeyConditionExpression:    aws.String("#s = :s"),
		ExpressionAttributeNames:  map[string]string{"#s": attrStream},
		ExpressionAttributeValues: map[string]types.AttributeValue{":s": &types.AttributeValueMemberS{Value: s.prefix + stream}},
		// A read right after a write must see it: the relay loads, then
		// appends with the version it loaded.
		ConsistentRead: aws.Bool(true),
	}
	var records []eventstore.Record
	for {
		out, err := s.client.Query(ctx, query)
		if err != nil {
			return nil, wrap(ctx, "load", err)
		}
		for _, item := range out.Items {
			rec, err := s.record(item)
			if err != nil {
				return nil, err
			}
			records = append(records, rec)
		}
		if len(out.LastEvaluatedKey) == 0 {
			return records, nil
		}
		query.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// Streams scans for the first event of every stream under the prefix. A
// Scan reads the whole table: fine at start-up for a small table.
func (s *Store) Streams(ctx context.Context) ([]string, error) {
	if err := s.usable(ctx); err != nil {
		return nil, err
	}
	scan := &dynamodb.ScanInput{
		TableName:                &s.table,
		ProjectionExpression:     aws.String("#s"),
		FilterExpression:         aws.String("#v = :one AND begins_with(#s, :prefix)"),
		ExpressionAttributeNames: map[string]string{"#s": attrStream, "#v": attrVersion},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":one":    &types.AttributeValueMemberN{Value: "1"},
			":prefix": &types.AttributeValueMemberS{Value: s.prefix},
		},
		ConsistentRead: aws.Bool(true),
	}
	if s.prefix == "" {
		// begins_with with an empty string is invalid in DynamoDB.
		scan.FilterExpression = aws.String("#v = :one")
		delete(scan.ExpressionAttributeValues, ":prefix")
	}
	var names []string
	for {
		out, err := s.client.Scan(ctx, scan)
		if err != nil {
			return nil, wrap(ctx, "list streams", err)
		}
		for _, item := range out.Items {
			name, ok := item[attrStream].(*types.AttributeValueMemberS)
			if !ok {
				return nil, errors.New("eventstore: dynamodb item without a stream name")
			}
			names = append(names, strings.TrimPrefix(name.Value, s.prefix))
		}
		if len(out.LastEvaluatedKey) == 0 {
			break
		}
		scan.ExclusiveStartKey = out.LastEvaluatedKey
	}
	slices.Sort(names)
	return names, nil
}

// Close marks the store closed. The client has nothing to release.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *Store) usable(ctx context.Context) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return eventstore.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("eventstore: %w", err)
	}
	return nil
}

func itemKey(stream string, version int64) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		attrStream:  &types.AttributeValueMemberS{Value: stream},
		attrVersion: &types.AttributeValueMemberN{Value: strconv.FormatInt(version, 10)},
	}
}

func (s *Store) record(item map[string]types.AttributeValue) (eventstore.Record, error) {
	str := func(name string) string {
		if v, ok := item[name].(*types.AttributeValueMemberS); ok {
			return v.Value
		}
		return ""
	}
	num, ok := item[attrVersion].(*types.AttributeValueMemberN)
	if !ok {
		return eventstore.Record{}, errors.New("eventstore: dynamodb item without a version")
	}
	version, err := strconv.ParseInt(num.Value, 10, 64)
	if err != nil {
		return eventstore.Record{}, fmt.Errorf("eventstore: dynamodb version %q: %w", num.Value, err)
	}
	recordedAt, err := time.Parse(time.RFC3339Nano, str(attrRecordedAt))
	if err != nil {
		return eventstore.Record{}, fmt.Errorf("eventstore: dynamodb recorded_at: %w", err)
	}
	return eventstore.Record{
		Stream: strings.TrimPrefix(str(attrStream), s.prefix), Version: version,
		Type: str(attrType), Data: []byte(str(attrData)), RecordedAt: recordedAt,
	}, nil
}

// wrap adds context, and puts ctx's own error first so errors.Is finds
// context.Canceled even when the SDK reports it in its own words.
func wrap(ctx context.Context, action string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("eventstore: dynamodb %s: %w", action, errors.Join(ctxErr, err))
	}
	return fmt.Errorf("eventstore: dynamodb %s: %w", action, err)
}

// backoff sleeps about attempt*25ms, half of it random so that racing
// writers spread out, or returns early when ctx ends.
func backoff(ctx context.Context, attempt int) error {
	step := time.Duration(attempt) * 25 * time.Millisecond
	// Jitter, not a secret: math/rand is the right tool.
	timer := time.NewTimer(step/2 + rand.N(step/2+1)) // #nosec G404 -- jitter only
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// itemSize is an item's size as DynamoDB counts it, for the attribute
// kinds this store writes: name bytes plus string bytes, numbers counted
// as their digits (a slight overestimate; DynamoDB packs them).
func itemSize(item map[string]types.AttributeValue) int {
	size := 0
	for name, value := range item {
		size += len(name)
		switch value := value.(type) {
		case *types.AttributeValueMemberS:
			size += len(value.Value)
		case *types.AttributeValueMemberN:
			size += len(value.Value)
		}
	}
	return size
}
