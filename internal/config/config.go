// Package config loads service settings from environment variables.
//
// The loader takes a getenv function instead of calling os.Getenv directly,
// so tests can pass a map and never touch the real process environment.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Config holds every setting the service reads at start-up.
type Config struct {
	// Addr is the TCP address the HTTP server listens on.
	Addr string
	// DataFile is the path of the local event log (JSON Lines).
	// Empty means "keep events in memory only".
	DataFile string
	// MaxParallel caps how many tool calls of one task run at the same time.
	MaxParallel int
	// Workers is how many tasks run at the same time (worker goroutines).
	Workers int
	// TaskTimeout bounds one whole task run, independent of the caller.
	TaskTimeout time.Duration
	// ShutdownTimeout bounds graceful shutdown: in-flight requests get this long.
	ShutdownTimeout time.Duration
	// LogLevel is the minimum slog level that gets written.
	LogLevel slog.Level
	// LogFormat is "json" (default, for machines) or "text" (for humans).
	LogFormat string
	// TraceEndpoint is the OTLP/HTTP traces URL; empty means tracing is off.
	// From OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, or OTEL_EXPORTER_OTLP_ENDPOINT
	// plus "/v1/traces" (the OpenTelemetry convention for the base URL).
	TraceEndpoint string
	// ServiceName names the service in traces (OTEL_SERVICE_NAME).
	ServiceName string
	// AnthropicKey is the Claude API key (ANTHROPIC_API_KEY). Unset: the
	// solve tool is off. A Secret, so it never shows in logs.
	AnthropicKey Secret
	// AnthropicBaseURL is the Claude API base URL (ANTHROPIC_BASE_URL); https only.
	AnthropicBaseURL string
	// Model is the Claude model id (AGENTRELAY_MODEL).
	Model string
	// AgentRuns bounds the sandbox runs of one solve (AGENTRELAY_AGENT_RUNS).
	AgentRuns int
	// DynamoDBTable, when set, keeps events in that DynamoDB table instead
	// of DataFile (AGENTRELAY_DYNAMODB_TABLE). Region and credentials come
	// from the AWS SDK's own chain (AWS_REGION, AWS_PROFILE, a role).
	DynamoDBTable string
	// SQSQueueURL, when set, hands tasks to workers through that SQS queue
	// instead of the in-process one (AGENTRELAY_SQS_QUEUE_URL).
	SQSQueueURL string
	// Mode is how the binary runs (AGENTRELAY_MODE): ModeLocal, a server with
	// its own workers; ModeLambdaHTTP, the Function URL handler; ModeLambdaWorker,
	// the SQS-fed worker.
	Mode string
	// AuthToken, when set, is required as "Authorization: Bearer <token>" on
	// every request but GET /healthz (AGENTRELAY_AUTH_TOKEN, or from SecretARN).
	// ModeLambdaHTTP refuses to start without one: its URL is public.
	AuthToken Secret
	// SecretARN names a Secrets Manager secret, a JSON object with
	// "anthropic_api_key" and "auth_token", read once at start-up
	// (AGENTRELAY_SECRET_ARN). It fills the two settings left unset.
	SecretARN string
	// Sandbox is where run_code runs (AGENTRELAY_SANDBOX): "docker" on this
	// machine, or "ecs", one Fargate task per run (see ECS).
	Sandbox string
	// ECS configures the Fargate sandbox (AGENTRELAY_ECS_*).
	ECS ECS
	// XRayLogGroup, when traces go to X-Ray's OTLP endpoint, is the log group
	// X-Ray writes the spans to (AGENTRELAY_XRAY_LOG_GROUP).
	XRayLogGroup string
	// AllowedHosts are more host names clients use (AGENTRELAY_ALLOWED_HOSTS, comma-separated).
	// See Hosts: a request naming any other host is refused.
	AllowedHosts []string
}

// The run modes.
const (
	ModeLocal        = "local"
	ModeLambdaHTTP   = "lambda-http"
	ModeLambdaWorker = "lambda-worker"
)

// ECS holds the Fargate sandbox's settings, all made by Terraform.
type ECS struct {
	Cluster       string   // AGENTRELAY_ECS_CLUSTER
	TaskPython    string   // AGENTRELAY_ECS_TASK_PYTHON: task definition family or ARN
	TaskNode      string   // AGENTRELAY_ECS_TASK_NODE
	Subnets       []string // AGENTRELAY_ECS_SUBNETS, comma-separated
	SecurityGroup string   // AGENTRELAY_ECS_SECURITY_GROUP
	LogGroup      string   // AGENTRELAY_ECS_LOG_GROUP: where the tasks' output lands
}

// Default returns the settings used when no variable is set.
func Default() Config {
	return Config{
		Addr:            "127.0.0.1:8080",
		DataFile:        "data/events.jsonl",
		MaxParallel:     4,
		Workers:         4,
		TaskTimeout:     30 * time.Second,
		ShutdownTimeout: 10 * time.Second,
		LogLevel:        slog.LevelInfo,
		LogFormat:       "json",
		ServiceName:     "agentrelay",
		// Defaults of the adapter and the agent, kept here as well so that
		// the configuration says in one place what runs.
		AnthropicBaseURL: "https://api.anthropic.com",
		Model:            "claude-opus-5-5",
		AgentRuns:        3,
		Mode:             ModeLocal,
		Sandbox:          "docker",
	}
}

// Load reads AGENTRELAY_* variables through getenv on top of Default.
// It reports every invalid variable at once, joined with errors.Join.
func Load(getenv func(string) string) (Config, error) {
	cfg := Default()
	var errs []error

	if v, ok := lookup(getenv, "AGENTRELAY_ADDR"); ok {
		cfg.Addr = v
	}
	// DataFile may be set to an empty string on purpose (memory only),
	// so "set but empty" is different from "not set". getenv cannot tell
	// those apart, so we use the explicit value "memory" instead.
	if path, ok := lookup(getenv, "AGENTRELAY_DATA_FILE"); ok {
		if path == "memory" {
			cfg.DataFile = ""
		} else {
			cfg.DataFile = path
		}
	}
	counts := []struct {
		name string
		dst  *int
	}{
		{"AGENTRELAY_MAX_PARALLEL", &cfg.MaxParallel},
		{"AGENTRELAY_WORKERS", &cfg.Workers},
		{"AGENTRELAY_AGENT_RUNS", &cfg.AgentRuns},
	}
	for _, setting := range counts {
		value, ok := lookup(getenv, setting.name)
		if !ok {
			continue
		}
		count, err := strconv.Atoi(value)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %w", setting.name, err))
		case count < 1 || count > 64:
			errs = append(errs, fmt.Errorf("%s: %d is outside 1..64", setting.name, count))
		default:
			*setting.dst = count
		}
	}
	durations := []struct {
		name string
		dst  *time.Duration
	}{
		{"AGENTRELAY_TASK_TIMEOUT", &cfg.TaskTimeout},
		{"AGENTRELAY_SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout},
	}
	for _, setting := range durations {
		value, ok := lookup(getenv, setting.name)
		if !ok {
			continue
		}
		dur, err := time.ParseDuration(value)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %w", setting.name, err))
		case dur <= 0:
			errs = append(errs, fmt.Errorf("%s: must be positive, got %s", setting.name, dur))
		default:
			*setting.dst = dur
		}
	}
	if level, ok := lookup(getenv, "AGENTRELAY_LOG_LEVEL"); ok {
		// slog.Level implements encoding.TextUnmarshaler: "debug", "info", "warn", "error".
		if err := cfg.LogLevel.UnmarshalText([]byte(level)); err != nil {
			errs = append(errs, fmt.Errorf("AGENTRELAY_LOG_LEVEL: %w", err))
		}
	}
	if format, ok := lookup(getenv, "AGENTRELAY_LOG_FORMAT"); ok {
		switch format {
		case "json", "text":
			cfg.LogFormat = format
		default:
			errs = append(errs, fmt.Errorf("AGENTRELAY_LOG_FORMAT: want json or text, got %q", format))
		}
	}

	if value, ok := lookup(getenv, "AGENTRELAY_ALLOWED_HOSTS"); ok {
		hosts, err := parseHosts(value)
		if err != nil {
			errs = append(errs, fmt.Errorf("AGENTRELAY_ALLOWED_HOSTS=%q: %w", value, err))
		}
		cfg.AllowedHosts = hosts
	}

	// The standard OpenTelemetry variables, read here like every other
	// setting, so tests can pass them through getenv.
	if endpoint, ok := lookup(getenv, "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"); ok {
		cfg.TraceEndpoint = endpoint
	} else if base, ok := lookup(getenv, "OTEL_EXPORTER_OTLP_ENDPOINT"); ok {
		cfg.TraceEndpoint = strings.TrimSuffix(base, "/") + "/v1/traces"
	}
	if cfg.TraceEndpoint != "" {
		if parsed, err := url.Parse(cfg.TraceEndpoint); err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			errs = append(errs, fmt.Errorf("OTEL_EXPORTER_OTLP_ENDPOINT: want an http(s) URL, got %q", cfg.TraceEndpoint))
		}
	}
	if key, ok := lookup(getenv, "ANTHROPIC_API_KEY"); ok {
		cfg.AnthropicKey = NewSecret(key)
	}
	if base, ok := lookup(getenv, "ANTHROPIC_BASE_URL"); ok {
		cfg.AnthropicBaseURL = base
	}
	// The key goes to this URL: plain http would send it in the clear. A
	// query or a user could hold a token that error messages then print.
	// Checked only with a key: without one the URL is never used.
	if parsed, err := url.Parse(cfg.AnthropicBaseURL); cfg.AnthropicKey.IsSet() &&
		(err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "") {
		errs = append(errs, errors.New("ANTHROPIC_BASE_URL: want an https URL without a user, password or query"))
	}
	if model, ok := lookup(getenv, "AGENTRELAY_MODEL"); ok {
		cfg.Model = model
	}
	errs = append(errs, loadRunSettings(getenv, &cfg)...)
	if table, ok := lookup(getenv, "AGENTRELAY_DYNAMODB_TABLE"); ok {
		if !validTableName(table) {
			errs = append(errs, fmt.Errorf("AGENTRELAY_DYNAMODB_TABLE: %q is not a DynamoDB table name", table))
		}
		cfg.DynamoDBTable = table
	}
	if queueURL, ok := lookup(getenv, "AGENTRELAY_SQS_QUEUE_URL"); ok {
		if parsed, err := url.Parse(queueURL); err != nil || parsed.Scheme != "https" || parsed.Host == "" {
			errs = append(errs, fmt.Errorf("AGENTRELAY_SQS_QUEUE_URL: want an https queue URL, got %q", queueURL))
		}
		cfg.SQSQueueURL = queueURL
	}
	if name, ok := lookup(getenv, "OTEL_SERVICE_NAME"); ok {
		cfg.ServiceName = name
	}

	if err := errors.Join(errs...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Hosts lists the host names a request may name (httpserver.Guard): localhost, the listen
// address's host and AGENTRELAY_ALLOWED_HOSTS. IP addresses are always accepted.
func (c Config) Hosts() []string {
	hosts := []string{"localhost"}
	if host, _, err := net.SplitHostPort(c.Addr); err == nil && host != "" {
		hosts = append(hosts, host)
	}
	return append(hosts, c.AllowedHosts...)
}

// parseHosts reads comma-separated host names: no ports, schemes or paths.
func parseHosts(value string) ([]string, error) {
	var hosts []string
	for host := range strings.SplitSeq(value, ",") {
		host = strings.ToLower(strings.TrimSpace(host))
		if host == "" || strings.ContainsAny(host, ":/@ \t") || strings.Contains(strings.TrimPrefix(host, "*."), "*") || host == "*." {
			return nil, errors.New("want host names separated by commas (or *.domain), with no port, scheme or path")
		}
		hosts = append(hosts, host)
	}
	return hosts, nil
}

// lookup returns the trimmed value and whether it is non-empty.
func lookup(getenv func(string) string, key string) (string, bool) {
	v := strings.TrimSpace(getenv(key))
	return v, v != ""
}

// validTableName follows DynamoDB's rule: 3 to 255 of a-z A-Z 0-9 _ - .
func validTableName(name string) bool {
	if len(name) < 3 || len(name) > 255 {
		return false
	}
	for _, r := range name {
		ok := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.'
		if !ok {
			return false
		}
	}
	return true
}

// MinECSTaskTimeout is the shortest task timeout that leaves a Fargate
// sandbox run time to start.
const MinECSTaskTimeout = 2 * time.Minute

// UsesAWS reports whether any setting needs AWS credentials.
func (c Config) UsesAWS() bool {
	return c.DynamoDBTable != "" || c.SQSQueueURL != "" || c.SecretARN != "" || c.Sandbox == "ecs" || c.TracesToXRay()
}

// TracesToXRay reports whether the traces endpoint is X-Ray's OTLP endpoint,
// which takes only requests signed with AWS credentials.
func (c Config) TracesToXRay() bool {
	parsed, err := url.Parse(c.TraceEndpoint)
	return err == nil && strings.HasPrefix(parsed.Hostname(), "xray.") && strings.HasSuffix(parsed.Hostname(), ".amazonaws.com")
}

// loadRunSettings reads the run mode, auth, secret, sandbox and X-Ray settings.
func loadRunSettings(getenv func(string) string, cfg *Config) []error {
	var errs []error
	if mode, ok := lookup(getenv, "AGENTRELAY_MODE"); ok {
		switch mode {
		case ModeLocal, ModeLambdaHTTP, ModeLambdaWorker:
			cfg.Mode = mode
		default:
			errs = append(errs, fmt.Errorf("AGENTRELAY_MODE: want %s, %s or %s, got %q", ModeLocal, ModeLambdaHTTP, ModeLambdaWorker, mode))
		}
	}
	if token, ok := lookup(getenv, "AGENTRELAY_AUTH_TOKEN"); ok {
		if len(token) < 16 {
			errs = append(errs, errors.New("AGENTRELAY_AUTH_TOKEN: at least 16 characters"))
		}
		cfg.AuthToken = NewSecret(token)
	}
	if arn, ok := lookup(getenv, "AGENTRELAY_SECRET_ARN"); ok {
		if !strings.HasPrefix(arn, "arn:aws:secretsmanager:") {
			errs = append(errs, fmt.Errorf("AGENTRELAY_SECRET_ARN: want a Secrets Manager ARN, got %q", arn))
		}
		cfg.SecretARN = arn
	}
	if cfg.Mode == ModeLambdaHTTP && !cfg.AuthToken.IsSet() && cfg.SecretARN == "" {
		errs = append(errs, errors.New("AGENTRELAY_MODE=lambda-http needs AGENTRELAY_AUTH_TOKEN or AGENTRELAY_SECRET_ARN: the URL is public"))
	}
	if sandbox, ok := lookup(getenv, "AGENTRELAY_SANDBOX"); ok {
		switch sandbox {
		case "docker", "ecs":
			cfg.Sandbox = sandbox
		default:
			errs = append(errs, fmt.Errorf("AGENTRELAY_SANDBOX: want docker or ecs, got %q", sandbox))
		}
	}
	ecs := []struct {
		name string
		dst  *string
	}{
		{"AGENTRELAY_ECS_CLUSTER", &cfg.ECS.Cluster},
		{"AGENTRELAY_ECS_TASK_PYTHON", &cfg.ECS.TaskPython},
		{"AGENTRELAY_ECS_TASK_NODE", &cfg.ECS.TaskNode},
		{"AGENTRELAY_ECS_SECURITY_GROUP", &cfg.ECS.SecurityGroup},
		{"AGENTRELAY_ECS_LOG_GROUP", &cfg.ECS.LogGroup},
	}
	for _, setting := range ecs {
		value, ok := lookup(getenv, setting.name)
		if ok {
			*setting.dst = value
		}
		if cfg.Sandbox == "ecs" && value == "" {
			errs = append(errs, fmt.Errorf("%s: required with AGENTRELAY_SANDBOX=ecs", setting.name))
		}
	}
	if subnets, ok := lookup(getenv, "AGENTRELAY_ECS_SUBNETS"); ok {
		for subnet := range strings.SplitSeq(subnets, ",") {
			if subnet = strings.TrimSpace(subnet); subnet != "" {
				cfg.ECS.Subnets = append(cfg.ECS.Subnets, subnet)
			}
		}
	}
	if cfg.Sandbox == "ecs" && len(cfg.ECS.Subnets) == 0 {
		errs = append(errs, errors.New("AGENTRELAY_ECS_SUBNETS: required with AGENTRELAY_SANDBOX=ecs"))
	}
	// A Fargate task needs tens of seconds to start: a short task timeout
	// would end every run_code before its code runs.
	if cfg.Sandbox == "ecs" && cfg.TaskTimeout < MinECSTaskTimeout {
		errs = append(errs, fmt.Errorf("AGENTRELAY_TASK_TIMEOUT: at least %s with AGENTRELAY_SANDBOX=ecs, got %s", MinECSTaskTimeout, cfg.TaskTimeout))
	}
	if group, ok := lookup(getenv, "AGENTRELAY_XRAY_LOG_GROUP"); ok {
		cfg.XRayLogGroup = group
	}
	return errs
}
