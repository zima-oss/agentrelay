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
