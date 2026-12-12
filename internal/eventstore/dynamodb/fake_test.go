package dynamodb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// fakeTable is DynamoDB reduced to what this adapter sends: transactions
// of ConditionCheck and Put with attribute_exists/attribute_not_exists on
// the key, a Query on the partition key, a Scan for version 1 under a
// prefix. It refuses any other expression, so if the adapter's requests
// change, these tests fail instead of quietly testing a different thing.
// The real service is checked by the same contract in aws_test.go.
type fakeTable struct {
	mu       sync.Mutex
	items    map[string]map[int64]map[string]types.AttributeValue
	pageSize int // items per Query/Scan page, to exercise paging
	calls    []any
}

func newFakeTable() *fakeTable {
	return &fakeTable{items: map[string]map[int64]map[string]types.AttributeValue{}, pageSize: 2}
}

func keyOf(item map[string]types.AttributeValue) (string, int64) {
	stream := item[attrStream].(*types.AttributeValueMemberS).Value
	version, _ := strconv.ParseInt(item[attrVersion].(*types.AttributeValueMemberN).Value, 10, 64)
	return stream, version
}

func (f *fakeTable) exists(stream string, version int64) bool {
	_, ok := f.items[stream][version]
	return ok
}

func (f *fakeTable) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, in)
	reasons := make([]types.CancellationReason, len(in.TransactItems))
	failed := false
	for i, action := range in.TransactItems {
		var ok bool
		switch {
		case action.ConditionCheck != nil:
			if aws.ToString(action.ConditionCheck.ConditionExpression) != "attribute_exists(#s)" {
				return nil, fmt.Errorf("fake: unexpected condition %q", aws.ToString(action.ConditionCheck.ConditionExpression))
			}
			ok = f.exists(keyOf(action.ConditionCheck.Key))
		case action.Put != nil:
			if aws.ToString(action.Put.ConditionExpression) != "attribute_not_exists(#s)" {
				return nil, fmt.Errorf("fake: unexpected condition %q", aws.ToString(action.Put.ConditionExpression))
			}
			if itemSize(action.Put.Item) > MaxItemBytes {
				return nil, errors.New("fake: ValidationException: Item size has exceeded the maximum allowed size")
			}
			ok = !f.exists(keyOf(action.Put.Item))
		default:
			return nil, fmt.Errorf("fake: unexpected action %d", i)
		}
		code := "None"
		if !ok {
			code, failed = "ConditionalCheckFailed", true
		}
		reasons[i] = types.CancellationReason{Code: aws.String(code)}
	}
	if failed {
		return nil, &types.TransactionCanceledException{Message: aws.String("Transaction cancelled"), CancellationReasons: reasons}
	}
	for _, action := range in.TransactItems {
		if action.Put != nil {
			stream, version := keyOf(action.Put.Item)
			if f.items[stream] == nil {
				f.items[stream] = map[int64]map[string]types.AttributeValue{}
			}
			f.items[stream][version] = action.Put.Item
		}
	}
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

// page returns items[start:start+pageSize] and the key to continue from.
func (f *fakeTable) page(all []map[string]types.AttributeValue, start map[string]types.AttributeValue) (
	[]map[string]types.AttributeValue, map[string]types.AttributeValue,
) {
	from := 0
	if start != nil {
		from, _ = strconv.Atoi(start["_offset"].(*types.AttributeValueMemberN).Value)
	}
	to := min(from+f.pageSize, len(all))
	var next map[string]types.AttributeValue
	if to < len(all) {
		next = map[string]types.AttributeValue{"_offset": &types.AttributeValueMemberN{Value: strconv.Itoa(to)}}
	}
	return all[from:to], next
}

func (f *fakeTable) Query(ctx context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if aws.ToString(in.KeyConditionExpression) != "#s = :s" || !aws.ToBool(in.ConsistentRead) {
		return nil, fmt.Errorf("fake: unexpected query %q (consistent %v)", aws.ToString(in.KeyConditionExpression), aws.ToBool(in.ConsistentRead))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, in)
	stream := in.ExpressionAttributeValues[":s"].(*types.AttributeValueMemberS).Value
	versions := make([]int64, 0, len(f.items[stream]))
	for version := range f.items[stream] {
		versions = append(versions, version)
	}
	slices.Sort(versions)
	all := make([]map[string]types.AttributeValue, 0, len(versions))
	for _, version := range versions {
		all = append(all, f.items[stream][version])
	}
	items, next := f.page(all, in.ExclusiveStartKey)
	return &dynamodb.QueryOutput{Items: items, LastEvaluatedKey: next}, nil
}

func (f *fakeTable) Scan(ctx context.Context, in *dynamodb.ScanInput, _ ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prefix := ""
	switch aws.ToString(in.FilterExpression) {
	case "#v = :one":
	case "#v = :one AND begins_with(#s, :prefix)":
		prefix = in.ExpressionAttributeValues[":prefix"].(*types.AttributeValueMemberS).Value
	default:
		return nil, fmt.Errorf("fake: unexpected filter %q", aws.ToString(in.FilterExpression))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, in)
	var all []map[string]types.AttributeValue
	for stream, versions := range f.items {
		if _, ok := versions[1]; ok && strings.HasPrefix(stream, prefix) {
			all = append(all, map[string]types.AttributeValue{attrStream: &types.AttributeValueMemberS{Value: stream}})
		}
	}
	// A real Scan returns pages in a stable order; map order is random.
	slices.SortFunc(all, func(a, b map[string]types.AttributeValue) int {
		return strings.Compare(a[attrStream].(*types.AttributeValueMemberS).Value, b[attrStream].(*types.AttributeValueMemberS).Value)
	})
	items, next := f.page(all, in.ExclusiveStartKey)
	return &dynamodb.ScanOutput{Items: items, LastEvaluatedKey: next}, nil
}
