package config

import (
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// env turns a map into a getenv function. Missing keys return "",
// exactly like os.Getenv does for unset variables.
func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoad(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		want    func(*Config) // edits Default() into the expected value
		wantErr []string      // substrings that must all appear in the error
	}{
		{
			name: "no variables gives defaults",
			env:  nil,
			want: func(*Config) {},
		},
		{
			name: "every variable set",
			env: map[string]string{
				"AGENTRELAY_ADDR":             ":9000",
				"AGENTRELAY_DATA_FILE":        "/tmp/x.jsonl",
				"AGENTRELAY_MAX_PARALLEL":     "8",
				"AGENTRELAY_WORKERS":          "2",
				"AGENTRELAY_TASK_TIMEOUT":     "1m",
				"AGENTRELAY_SHUTDOWN_TIMEOUT": "2s",
				"AGENTRELAY_LOG_LEVEL":        "debug",
				"AGENTRELAY_LOG_FORMAT":       "text",
				"AGENTRELAY_ALLOWED_HOSTS":    "api.example.com, Svc.Internal",
			},
			want: func(c *Config) {
				c.Addr = ":9000"
				c.DataFile = "/tmp/x.jsonl"
				c.MaxParallel = 8
				c.Workers = 2
				c.TaskTimeout = time.Minute
				c.ShutdownTimeout = 2 * time.Second
				c.LogLevel = slog.LevelDebug
				c.LogFormat = "text"
				c.AllowedHosts = []string{"api.example.com", "svc.internal"}
			},
		},
		{
			name: "memory keyword clears the data file",
			env:  map[string]string{"AGENTRELAY_DATA_FILE": "memory"},
			want: func(c *Config) { c.DataFile = "" },
		},
		{
			name: "whitespace-only value counts as unset",
			env:  map[string]string{"AGENTRELAY_ADDR": "   "},
			want: func(*Config) {},
		},
		{
			name: "all bad values are reported together",
			env: map[string]string{
				"AGENTRELAY_MAX_PARALLEL":     "zero",
				"AGENTRELAY_WORKERS":          "0",
				"AGENTRELAY_TASK_TIMEOUT":     "-1s",
				"AGENTRELAY_SHUTDOWN_TIMEOUT": "soon",
				"AGENTRELAY_LOG_LEVEL":        "loud",
				"AGENTRELAY_LOG_FORMAT":       "xml",
				"AGENTRELAY_ALLOWED_HOSTS":    "api.example.com:443",
			},
			wantErr: []string{
				"AGENTRELAY_MAX_PARALLEL", "AGENTRELAY_WORKERS", "AGENTRELAY_TASK_TIMEOUT",
				"AGENTRELAY_SHUTDOWN_TIMEOUT", "AGENTRELAY_LOG_LEVEL", "AGENTRELAY_LOG_FORMAT",
				"AGENTRELAY_ALLOWED_HOSTS",
			},
		},
		{
			name: "on Lambda with a Fargate sandbox",
			env: map[string]string{
				"AGENTRELAY_MODE": "lambda-http", "AGENTRELAY_SECRET_ARN": "arn:aws:secretsmanager:us-east-1:123456789012:secret:agentrelay-AbCdEf",
				"AGENTRELAY_SANDBOX": "ecs", "AGENTRELAY_ECS_CLUSTER": "agentrelay", "AGENTRELAY_ECS_TASK_PYTHON": "agentrelay-python",
				"AGENTRELAY_ECS_TASK_NODE": "agentrelay-node", "AGENTRELAY_ECS_SUBNETS": "subnet-1, subnet-2",
				"AGENTRELAY_ECS_SECURITY_GROUP": "sg-1", "AGENTRELAY_ECS_LOG_GROUP": "/agentrelay/sandbox",
				"AGENTRELAY_XRAY_LOG_GROUP": "/agentrelay/spans", "AGENTRELAY_ALLOWED_HOSTS": "*.lambda-url.us-east-1.on.aws",
				"AGENTRELAY_TASK_TIMEOUT": "300s",
			},
			want: func(c *Config) {
				c.Mode = ModeLambdaHTTP
				c.SecretARN = "arn:aws:secretsmanager:us-east-1:123456789012:secret:agentrelay-AbCdEf"
				c.Sandbox = "ecs"
				c.ECS = ECS{Cluster: "agentrelay", TaskPython: "agentrelay-python", TaskNode: "agentrelay-node",
					Subnets: []string{"subnet-1", "subnet-2"}, SecurityGroup: "sg-1", LogGroup: "/agentrelay/sandbox"}
				c.XRayLogGroup = "/agentrelay/spans"
				c.AllowedHosts = []string{"*.lambda-url.us-east-1.on.aws"}
				c.TaskTimeout = 300 * time.Second
			},
		},
		{
			name: "a public URL needs a token; ecs needs its settings",
			env: map[string]string{"AGENTRELAY_MODE": "lambda-http", "AGENTRELAY_SANDBOX": "ecs", "AGENTRELAY_AUTH_TOKEN": "short",
				"AGENTRELAY_ALLOWED_HOSTS": "*.", "AGENTRELAY_SECRET_ARN": "secret"},
			wantErr: []string{"AGENTRELAY_AUTH_TOKEN", "AGENTRELAY_ECS_CLUSTER", "AGENTRELAY_ECS_SUBNETS",
				"AGENTRELAY_ALLOWED_HOSTS", "AGENTRELAY_SECRET_ARN", "AGENTRELAY_TASK_TIMEOUT: at least 2m0s"},
		},
		{
			name:    "lambda-http without any token",
			env:     map[string]string{"AGENTRELAY_MODE": "lambda-http"},
			wantErr: []string{"the URL is public"},
		},
		{
			name:    "unknown mode and sandbox",
			env:     map[string]string{"AGENTRELAY_MODE": "k8s", "AGENTRELAY_SANDBOX": "vm"},
			wantErr: []string{"AGENTRELAY_MODE", "AGENTRELAY_SANDBOX"},
		},
		{
			name: "AWS data plane",
			env: map[string]string{
				"AGENTRELAY_DYNAMODB_TABLE": "agentrelay-events",
				"AGENTRELAY_SQS_QUEUE_URL":  "https://sqs.us-east-1.amazonaws.com/123456789012/agentrelay-tasks",
			},
			want: func(c *Config) {
				c.DynamoDBTable = "agentrelay-events"
				c.SQSQueueURL = "https://sqs.us-east-1.amazonaws.com/123456789012/agentrelay-tasks"
			},
		},
		{
			name:    "bad AWS names",
			env:     map[string]string{"AGENTRELAY_DYNAMODB_TABLE": "no spaces", "AGENTRELAY_SQS_QUEUE_URL": "sqs/tasks"},
			wantErr: []string{"AGENTRELAY_DYNAMODB_TABLE", "AGENTRELAY_SQS_QUEUE_URL"},
		},
		{
			name: "Claude API settings",
			env: map[string]string{
				"ANTHROPIC_API_KEY": "sk-ant-xyz", "ANTHROPIC_BASE_URL": "https://proxy.internal/anthropic",
				"AGENTRELAY_MODEL": "claude-sonnet-5-5", "AGENTRELAY_AGENT_RUNS": "5",
			},
			want: func(c *Config) {
				c.AnthropicKey = NewSecret("sk-ant-xyz")
				c.AnthropicBaseURL = "https://proxy.internal/anthropic"
				c.Model = "claude-sonnet-5-5"
				c.AgentRuns = 5
			},
		},
		{
			name:    "the Claude API only over https",
			env:     map[string]string{"ANTHROPIC_API_KEY": "k", "ANTHROPIC_BASE_URL": "http://api.anthropic.com"},
			wantErr: []string{"ANTHROPIC_BASE_URL"},
		},
		{
			name:    "no password in the Claude API URL",
			env:     map[string]string{"ANTHROPIC_API_KEY": "k", "ANTHROPIC_BASE_URL": "https://u:hunter2@api.anthropic.com"},
			wantErr: []string{"ANTHROPIC_BASE_URL"},
		},
		{
			name:    "no token in the Claude API URL's query",
			env:     map[string]string{"ANTHROPIC_API_KEY": "k", "ANTHROPIC_BASE_URL": "https://gw.internal/?token=abc"},
			wantErr: []string{"ANTHROPIC_BASE_URL"},
		},
		{
			name: "an http Claude API URL is fine while no key uses it",
			env:  map[string]string{"ANTHROPIC_BASE_URL": "http://localhost:3128"},
			want: func(c *Config) { c.AnthropicBaseURL = "http://localhost:3128" },
		},
		{
			name: "OTLP base endpoint gets the traces path",
			env:  map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4318/", "OTEL_SERVICE_NAME": "relay-dev"},
			want: func(c *Config) {
				c.TraceEndpoint = "http://127.0.0.1:4318/v1/traces"
				c.ServiceName = "relay-dev"
			},
		},
		{
			name: "OTLP traces endpoint wins and is used as is",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_ENDPOINT":        "http://ignored:4318",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "https://collector.internal/custom",
			},
			want: func(c *Config) { c.TraceEndpoint = "https://collector.internal/custom" },
		},
		{
			name:    "OTLP endpoint must be a URL",
			env:     map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "localhost:4318"},
			wantErr: []string{"OTEL_EXPORTER_OTLP_ENDPOINT"},
		},
		{
			name:    "parallelism out of range",
			env:     map[string]string{"AGENTRELAY_MAX_PARALLEL": "65"},
			wantErr: []string{"outside 1..64"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Load(env(tt.env))
			if len(tt.wantErr) > 0 {
				if err == nil {
					t.Fatalf("Load() error = nil, want error containing %q", tt.wantErr)
				}
				for _, s := range tt.wantErr {
					if !strings.Contains(err.Error(), s) {
						t.Errorf("error %q does not mention %q", err, s)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			want := Default()
			tt.want(&want)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("Load() = %+v\nwant      %+v", got, want)
			}
		})
	}
}

func TestHosts(t *testing.T) {
	cfg := Default()
	cfg.Addr = "svc.internal:8080"
	cfg.AllowedHosts = []string{"api.example.com"}
	got := cfg.Hosts()
	for _, want := range []string{"localhost", "svc.internal", "api.example.com"} {
		if !slices.Contains(got, want) {
			t.Errorf("Hosts() = %v: %s missing", got, want)
		}
	}
}

// The X-Ray endpoint is recognised by its host, with or without a port.
func TestTracesToXRay(t *testing.T) {
	for endpoint, want := range map[string]bool{
		"https://xray.us-east-1.amazonaws.com/v1/traces":     true,
		"https://xray.us-east-1.amazonaws.com:443/v1/traces": true,
		"http://127.0.0.1:4318/v1/traces":                    false,
		"https://xray.example.com/v1/traces":                 false,
		"":                                                   false,
	} {
		if got := (Config{TraceEndpoint: endpoint}).TracesToXRay(); got != want {
			t.Errorf("%q: %v, want %v", endpoint, got, want)
		}
	}
}
