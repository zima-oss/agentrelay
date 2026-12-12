//go:build aws

// The contract against real SQS: run by hand with `just test-aws` (needs
// AWS credentials, e.g. `aws login` with AWS_PROFILE set). Each subtest creates
// its own throwaway queue and deletes it afterwards; the app's own queue
// is not touched. Costs nothing within the free tier.
package sqs

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/zima-oss/agentrelay/internal/queue"
	"github.com/zima-oss/agentrelay/internal/queue/queuetest"
)

func TestContractOnAWS(t *testing.T) {
	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client := sqs.NewFromConfig(cfg)
	run := time.Now().UnixNano()
	var n atomic.Int32
	queuetest.Run(t, func(t *testing.T) queue.Queue {
		created, err := client.CreateQueue(ctx, &sqs.CreateQueueInput{
			QueueName:  aws.String(fmt.Sprintf("agentrelay-contract-%d-%d", run, n.Add(1))),
			Attributes: map[string]string{"VisibilityTimeout": "60"},
			Tags:       map[string]string{"project": "agentrelay"},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := client.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: created.QueueUrl}); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		})
		q, err := New(Options{Client: client, QueueURL: aws.ToString(created.QueueUrl)})
		if err != nil {
			t.Fatal(err)
		}
		return q
	})
}
