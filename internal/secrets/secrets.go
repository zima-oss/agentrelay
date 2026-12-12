// Package secrets reads agentrelay's secrets from AWS Secrets Manager.
//
// One secret, a JSON object, holds both:
//
//	{"anthropic_api_key": "sk-ant-...", "auth_token": "..."}
//
// Terraform makes the secret empty; the operator puts the value in once with
// the AWS CLI, so it never passes through Terraform's state. The Lambdas
// read it once per cold start: one call, and the values stay in memory as
// config.Secret, which never prints.
package secrets

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"

	"github.com/zima-oss/agentrelay/internal/config"
)

// API is the call this package makes; *secretsmanager.Client has it.
type API interface {
	GetSecretValue(ctx context.Context, in *secretsmanager.GetSecretValueInput, opts ...func(*secretsmanager.Options)) (*secretsmanager.GetSecretValueOutput, error)
}

// Values are the secret's fields. Either may be empty.
type Values struct {
	AnthropicKey config.Secret
	AuthToken    config.Secret
}

// Load reads and decodes the secret. Unknown fields are an error, so a
// misspelt name does not leave a setting silently empty. Error messages
// never quote the secret's content.
func Load(ctx context.Context, client API, arn string) (Values, error) {
	out, err := client.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: &arn})
	if err != nil {
		return Values{}, fmt.Errorf("secrets: read %s: %w", arn, err)
	}
	if out.SecretString == nil {
		return Values{}, fmt.Errorf("secrets: %s has no string value; put one with `aws secretsmanager put-secret-value`", arn)
	}
	var fields struct {
		AnthropicKey string `json:"anthropic_api_key"`
		AuthToken    string `json:"auth_token"`
	}
	decoder := json.NewDecoder(bytes.NewReader([]byte(aws.ToString(out.SecretString))))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&fields); err != nil {
		var syntax *json.SyntaxError
		if errors.As(err, &syntax) {
			return Values{}, fmt.Errorf("secrets: %s is not a JSON object (at byte %d)", arn, syntax.Offset)
		}
		return Values{}, fmt.Errorf("secrets: %s: want only anthropic_api_key and auth_token", arn)
	}
	return Values{AnthropicKey: config.NewSecret(fields.AnthropicKey), AuthToken: config.NewSecret(fields.AuthToken)}, nil
}
