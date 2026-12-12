//go:build aws

// The sandbox contract on real Fargate: run by hand with `just test-aws-sandbox`
// after `terraform apply -var sandbox_enabled=true` (needs AWS credentials,
// e.g. `aws login` with AWS_PROFILE set). Every case starts a task (about half a
// minute each, about $0.0003 each at Fargate's one-minute minimum).
package ecs

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	"github.com/aws/aws-sdk-go-v2/service/ecs"

	"github.com/zima-oss/agentrelay/internal/sandbox"
	"github.com/zima-oss/agentrelay/internal/sandbox/sandboxtest"
)

func TestContractOnAWS(t *testing.T) {
	env := func(name string) string {
		value := os.Getenv(name)
		if value == "" {
			t.Fatalf("%s is not set (see `just test-aws-sandbox`)", name)
		}
		return value
	}
	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	runner, err := New(Options{
		ECS: ecs.NewFromConfig(cfg), Logs: cloudwatchlogs.NewFromConfig(cfg),
		Cluster:       env("AGENTRELAY_ECS_CLUSTER"),
		Subnets:       strings.Split(env("AGENTRELAY_ECS_SUBNETS"), ","),
		SecurityGroup: env("AGENTRELAY_ECS_SECURITY_GROUP"),
		LogGroup:      env("AGENTRELAY_ECS_LOG_GROUP"),
		TaskDefinitions: map[sandbox.Language]string{
			sandbox.Python: env("AGENTRELAY_ECS_TASK_PYTHON"), sandbox.Node: env("AGENTRELAY_ECS_TASK_NODE"),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sandboxtest.Contract(t, runner, sandboxtest.Options{Languages: sandbox.Languages, Isolated: true})
}
