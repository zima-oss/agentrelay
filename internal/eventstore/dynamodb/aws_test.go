//go:build aws

// The contract against a real DynamoDB table: run by hand with
// `just test-aws` after `terraform apply` (needs AWS credentials, e.g.
// `aws login` with AWS_PROFILE set, and AGENTRELAY_DYNAMODB_TABLE). Each subtest
// writes under its own prefix and deletes its items afterwards. Costs a
// fraction of a cent on an on-demand table.
package dynamodb

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/eventstore/eventstoretest"
)

func TestContractOnAWS(t *testing.T) {
	table := os.Getenv("AGENTRELAY_DYNAMODB_TABLE")
	if table == "" {
		t.Fatal("AGENTRELAY_DYNAMODB_TABLE is not set")
	}
	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	client := dynamodb.NewFromConfig(cfg)
	run := fmt.Sprintf("contract-%d/", time.Now().UnixNano())
	eventstoretest.Run(t, func(t *testing.T) eventstore.Store {
		store, err := New(Options{Client: client, Table: table, Prefix: run + t.Name() + "/"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { deleteAll(t, client, table, store) })
		return store
	})
}

// deleteAll removes every item the store wrote, through a fresh store on
// the same prefix (the test may have closed its own).
func deleteAll(t *testing.T, client *dynamodb.Client, table string, used *Store) {
	t.Helper()
	ctx := context.Background()
	store, _ := New(Options{Client: client, Table: table, Prefix: used.prefix})
	streams, err := store.Streams(ctx)
	if err != nil {
		t.Errorf("cleanup: %v", err)
		return
	}
	for _, stream := range streams {
		records, err := store.Load(ctx, stream)
		if err != nil {
			t.Errorf("cleanup: %v", err)
			return
		}
		for _, rec := range records {
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String(table), Key: itemKey(used.prefix+stream, rec.Version),
			})
			if err != nil {
				t.Errorf("cleanup: %v", err)
				return
			}
		}
	}
}
