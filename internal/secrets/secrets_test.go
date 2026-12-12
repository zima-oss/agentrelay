package secrets

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
)

type fake struct {
	value *string
	err   error
}

func (f fake) GetSecretValue(context.Context, *secretsmanager.GetSecretValueInput, ...func(*secretsmanager.Options)) (*secretsmanager.GetSecretValueOutput, error) {
	return &secretsmanager.GetSecretValueOutput{SecretString: f.value}, f.err
}

const arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:agentrelay-AbCdEf"

func TestLoad(t *testing.T) {
	values, err := Load(context.Background(), fake{value: aws.String(`{"anthropic_api_key":"sk-ant-1","auth_token":"tok"}`)}, arn)
	if err != nil || values.AnthropicKey.Reveal() != "sk-ant-1" || values.AuthToken.Reveal() != "tok" {
		t.Fatalf("values %v, err %v", values, err)
	}
}

// Bad secrets fail with a message that never contains the secret itself.
func TestBadSecrets(t *testing.T) {
	for name, client := range map[string]fake{
		"unreadable":    {err: errors.New("AccessDenied")},
		"empty":         {},
		"not JSON":      {value: aws.String("sk-ant-SECRETVALUE")},
		"unknown field": {value: aws.String(`{"anthropic_key":"sk-ant-SECRETVALUE"}`)},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Load(context.Background(), client, arn)
			if err == nil || strings.Contains(err.Error(), "SECRETVALUE") {
				t.Fatalf("err %v", err)
			}
		})
	}
}
