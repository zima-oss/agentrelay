// Command agentrelay runs the relay: HTTP API at /v1, MCP at /mcp.
//
// main stays tiny; all the work is in run, which takes its dependencies
// (context, environment, log output) as arguments. That makes the whole
// program testable in-process: a test calls run with a fake environment
// and cancels the context to "send SIGTERM".
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"

	"github.com/zima-oss/agentrelay/internal/agent"
	"github.com/zima-oss/agentrelay/internal/awslambda"
	"github.com/zima-oss/agentrelay/internal/config"
	"github.com/zima-oss/agentrelay/internal/eventstore"
	dynamostore "github.com/zima-oss/agentrelay/internal/eventstore/dynamodb"
	"github.com/zima-oss/agentrelay/internal/eventstore/file"
	"github.com/zima-oss/agentrelay/internal/eventstore/memory"
	"github.com/zima-oss/agentrelay/internal/httpapi"
	"github.com/zima-oss/agentrelay/internal/httpserver"
	"github.com/zima-oss/agentrelay/internal/llm/anthropic"
	"github.com/zima-oss/agentrelay/internal/mcpserver"
	"github.com/zima-oss/agentrelay/internal/queue"
	"github.com/zima-oss/agentrelay/internal/queue/inproc"
	sqsqueue "github.com/zima-oss/agentrelay/internal/queue/sqs"
	"github.com/zima-oss/agentrelay/internal/relay"
	"github.com/zima-oss/agentrelay/internal/sandbox"
	"github.com/zima-oss/agentrelay/internal/sandbox/docker"
	ecsrunner "github.com/zima-oss/agentrelay/internal/sandbox/ecs"
	"github.com/zima-oss/agentrelay/internal/secrets"
	"github.com/zima-oss/agentrelay/internal/telemetry"
	"github.com/zima-oss/agentrelay/internal/tools"
	"github.com/zima-oss/agentrelay/internal/worker"
)

// relayStopTimeout bounds how long interrupted task runs get to record
// their state after the HTTP grace period. Tools watch ctx, so this is short.
const relayStopTimeout = 5 * time.Second

// version is set at build time: go build -ldflags "-X main.version=v0.1.0".
var version = "dev"

func main() {
	// NotifyContext cancels ctx on Ctrl-C (SIGINT) or SIGTERM (what Docker,
	// ECS and Kubernetes send before killing a process).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Getenv, os.Stderr, nil); err != nil {
		fmt.Fprintln(os.Stderr, "agentrelay:", err)
		os.Exit(1)
	}
}

// run starts the server and blocks until ctx is cancelled, then shuts down
// gracefully. ready, if not nil, is called with the listening address.
func run(ctx context.Context, getenv func(string) string, logOut io.Writer, ready func(net.Addr)) (runErr error) {
	cfg, err := config.Load(getenv)
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	log := newLogger(cfg, logOut)

	// AWS: one SDK config for everything AWS, from the SDK's own chain
	// (AWS_REGION, AWS_PROFILE after `aws login`, or the Lambda's role).
	// Not loaded at all when nothing uses AWS.
	var awsCfg aws.Config
	if cfg.UsesAWS() {
		if awsCfg, err = awsconfig.LoadDefaultConfig(ctx); err != nil {
			return fmt.Errorf("aws config: %w", err)
		}
		if awsCfg.Region == "" {
			return errors.New("aws config: no region; set AWS_REGION (us-east-1) or a profile with one")
		}
	}
	var secretsClient secrets.API
	if cfg.SecretARN != "" {
		secretsClient = secretsmanager.NewFromConfig(awsCfg)
	}
	if err := applySecrets(ctx, &cfg, secretsClient); err != nil {
		return err
	}

	// Tracing next, so its deferred Shutdown runs last and flushes the
	// spans of everything below. No endpoint: a no-op provider.
	tel, err := telemetry.New(ctx, cfg.TraceEndpoint, cfg.ServiceName, version, traceOptions(cfg, awsCfg)...)
	if err != nil {
		return err
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), relayStopTimeout)
		defer cancel()
		runErr = errors.Join(runErr, tel.Shutdown(flushCtx))
	}()

	store, err := openStore(cfg, awsCfg, log)
	if err != nil {
		return err
	}
	// defer runs in reverse order: the store is closed last, after the
	// server stopped and running tasks finished (see below).
	defer func() {
		// Join, so a failed close is reported next to any earlier error.
		runErr = errors.Join(runErr, store.Close())
	}()

	// run_code runs in throwaway docker containers (internal/sandbox/docker)
	// or Fargate tasks (internal/sandbox/ecs). Without docker the server still
	// starts; run_code calls then fail with the reason, recorded in the task.
	baseRunner, err := newRunner(cfg, awsCfg)
	if err != nil {
		return err
	}
	runner := sandbox.Traced(baseRunner, tel.Tracer("agentrelay/sandbox"))
	builtins := append(tools.Builtins(), tools.RunCode(runner))
	solve, err := newSolve(cfg, runner, tel)
	if err != nil {
		return err
	}
	if solve != nil {
		builtins = append(builtins, *solve)
	}
	reg, err := tools.NewRegistry(builtins...)
	if err != nil {
		return err
	}
	// The in-process queue loses its messages on exit; ResumeOpen below
	// rebuilds them from the store, which does not. On SQS the messages
	// survive, so ResumeOpen may add a duplicate: harmless, see queue.
	jobs, err := openQueue(cfg, awsCfg)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, jobs.Close()) }()
	rly, err := relay.New(relay.Options{
		Store: store, Queue: jobs, Tools: reg, Tracer: tel.Tracer("agentrelay/relay"),
		MaxParallel: cfg.MaxParallel, TaskTimeout: cfg.TaskTimeout, Logger: log,
	})
	if err != nil {
		return err
	}
	handler := newHandler(cfg, rly, log, tel)

	// On Lambda the runtime takes over: it calls the handler once per event
	// and freezes the process in between. It never returns; the deferred
	// closes above do not run, which is fine: nothing buffers but the spans,
	// and those are flushed after every invocation.
	flush := func(ctx context.Context) {
		if err := tel.Flush(ctx); err != nil {
			log.WarnContext(ctx, "flushing spans failed", "err", err)
		}
	}
	switch cfg.Mode {
	case config.ModeLambdaHTTP:
		log.InfoContext(ctx, "agentrelay on Lambda: HTTP", "version", version, "solve", solve != nil, "sandbox", cfg.Sandbox)
		lambda.StartWithOptions(awslambda.HTTP(handler, flush), lambda.WithContext(ctx))
		return nil
	case config.ModeLambdaWorker:
		log.InfoContext(ctx, "agentrelay on Lambda: worker", "version", version, "solve", solve != nil, "sandbox", cfg.Sandbox)
		lambda.StartWithOptions(awslambda.SQS(rly, log, flush), lambda.WithContext(ctx))
		return nil
	}

	// Tasks a crash or shutdown left half way go back on the queue first,
	// then the workers start. This is what makes a restart finish them.
	resumed, err := rly.ResumeOpen(ctx)
	if err != nil {
		return fmt.Errorf("resume open tasks: %w", err)
	}
	// Workers get their own context: they stop claiming during shutdown,
	// after the HTTP server, not the moment the signal arrives.
	workCtx, stopClaiming := context.WithCancel(context.WithoutCancel(ctx))
	workersDone := make(chan struct{})
	go func() {
		defer close(workersDone)
		// Serve fails only on missing options, which are set right here.
		_ = worker.Serve(workCtx, worker.Options{Queue: jobs, Runner: rly, Concurrency: cfg.Workers, Logger: log})
	}()
	// On any early return below (listen failed), stop the workers before
	// the store closes. On the normal path this runs after the shutdown
	// sequence and finds everything stopped already.
	defer func() {
		stopClaiming()
		stopCtx, cancel := context.WithTimeout(context.Background(), relayStopTimeout)
		defer cancel()
		runErr = errors.Join(runErr, rly.Shutdown(stopCtx))
		// Bounded: a tool that ignores its ctx must not hang the exit.
		select {
		case <-workersDone:
		case <-stopCtx.Done():
		}
	}()

	// Listen first, serve second: we know the real address (useful with
	// port 0 in tests) and a "port in use" error comes back right here.
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	srv := &http.Server{
		Handler: handler,
		// Slowloris protection: a client must send headers within 5s.
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		// No WriteTimeout: submit_task may legitimately run for up to
		// TaskTimeout. A WriteTimeout shorter than that would cut answers.
		ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	// Serve in a goroutine; the buffered channel lets it exit even if
	// nobody reads the error (no goroutine leak).
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(listener) }()
	log.InfoContext(ctx, "agentrelay started", "addr", listener.Addr().String(), "version", version,
		"data_file", cfg.DataFile, "max_parallel", cfg.MaxParallel, "workers", cfg.Workers, "resumed_tasks", resumed, "trace_endpoint", cfg.TraceEndpoint,
		"solve", solve != nil, "model", cfg.Model)
	if ready != nil {
		ready(listener.Addr())
	}

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err) // the server died on its own
	case <-ctx.Done():
		log.InfoContext(ctx, "shutting down", "timeout", cfg.ShutdownTimeout.String())
	}

	// Graceful shutdown, in order, all within ShutdownTimeout:
	// 1. srv.Shutdown: stop accepting connections, wait for in-flight
	//    requests (run_code and get_task with wait_s can take a while).
	// 2. Workers stop claiming; running tasks get the rest of the grace
	//    period to finish.
	// 3. rly.Shutdown: interrupt whatever still runs. Interrupted calls stay
	//    open in the log; the next start queues them again (ResumeOpen).
	// 4. Queue and store close (deferred above), when nobody writes any more.
	// Fresh contexts: ctx is already cancelled, we need new deadlines.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	var errs []error
	if err := srv.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
	}
	stopClaiming()
	select {
	case <-workersDone:
	case <-shutdownCtx.Done():
		log.WarnContext(ctx, "grace period over; interrupting running tasks")
	}
	// Its own small budget: if step 1 used up the grace period,
	// shutdownCtx is already expired and would not wait at all.
	stopCtx, cancelStop := context.WithTimeout(context.Background(), relayStopTimeout)
	defer cancelStop()
	if err := rly.Shutdown(stopCtx); err != nil {
		errs = append(errs, fmt.Errorf("stopping task runs: %w", err))
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		errs = append(errs, fmt.Errorf("serve: %w", err))
	}
	if len(errs) == 0 {
		log.InfoContext(ctx, "stopped cleanly")
	}
	return errors.Join(errs...)
}

func newLogger(cfg config.Config, out io.Writer) *slog.Logger {
	opts := &slog.HandlerOptions{Level: cfg.LogLevel}
	var handler slog.Handler = slog.NewJSONHandler(out, opts)
	if cfg.LogFormat == "text" {
		handler = slog.NewTextHandler(out, opts)
	}
	return slog.New(handler)
}

// sqsRetryDelay keeps a retried task's message hidden for a moment, so a
// failure that lasts a few seconds does not use up every attempt at once.
const sqsRetryDelay = 5 * time.Second

// openQueue picks SQS when a queue URL is set, else the in-process queue.
func openQueue(cfg config.Config, awsCfg aws.Config) (queue.Queue, error) {
	if cfg.SQSQueueURL == "" {
		return inproc.New(), nil
	}
	jobs, err := sqsqueue.New(sqsqueue.Options{
		Client: sqs.NewFromConfig(awsCfg), QueueURL: cfg.SQSQueueURL,
		RetryDelay: sqsRetryDelay,
	})
	if err != nil {
		return nil, fmt.Errorf("sqs queue: %w", err)
	}
	return jobs, nil
}

func openStore(cfg config.Config, awsCfg aws.Config, log *slog.Logger) (eventstore.Store, error) {
	if cfg.DynamoDBTable != "" {
		log.Info("event store is DynamoDB", "table", cfg.DynamoDBTable, "region", awsCfg.Region)
		store, err := dynamostore.New(dynamostore.Options{Client: dynamodb.NewFromConfig(awsCfg), Table: cfg.DynamoDBTable,
			// The relay's streams live under tasks/; anything else in the table
			// (the contract tests' leftovers) is never listed or resumed.
			Prefix: "tasks/",
		})
		if err != nil {
			return nil, fmt.Errorf("dynamodb store: %w", err)
		}
		return store, nil
	}
	if cfg.DataFile == "" {
		log.Warn("event store is in memory: tasks are lost on restart")
		return memory.New(), nil
	}
	store, err := file.Open(cfg.DataFile, file.Options{Logger: log})
	if err != nil {
		return nil, err
	}
	return store, nil
}

// newSolve builds the solve tool: the agent loop on the Claude API and the
// sandbox. No key, no tool (nil): the rest of the server works without it.
// The key leaves its Secret here, once, for the client that sends it.
func newSolve(cfg config.Config, runner sandbox.Runner, tel *telemetry.Telemetry) (*tools.Tool, error) {
	if !cfg.AnthropicKey.IsSet() {
		return nil, nil
	}
	model, err := anthropic.New(anthropic.Options{
		APIKey: cfg.AnthropicKey.Reveal(), BaseURL: cfg.AnthropicBaseURL, Model: cfg.Model,
		Tracer: tel.Tracer("agentrelay/llm"),
	})
	if err != nil {
		return nil, fmt.Errorf("claude api: %w", err)
	}
	solver, err := agent.New(agent.Options{
		Model: model, Runner: runner, MaxRuns: cfg.AgentRuns, Tracer: tel.Tracer("agentrelay/agent"),
	})
	if err != nil {
		return nil, fmt.Errorf("agent: %w", err)
	}
	tool := tools.Solve(solver.Solve)
	return &tool, nil
}

// newHandler is every route behind its guards, the same locally and on
// Lambda. From the inside out: the routes; Bearer, when a token is set;
// Guard, which refuses unknown Host names (DNS rebinding) and cross-origin
// browser writes; Middleware, which logs every request, refusals too; and
// otelhttp, outermost, which starts a span per request and continues a
// client's trace from its traceparent header.
func newHandler(cfg config.Config, rly *relay.Relay, log *slog.Logger, tel *telemetry.Telemetry) http.Handler {
	// A Fargate run needs about a minute before it starts the code.
	var runCodeWait time.Duration
	if cfg.Sandbox == "ecs" {
		runCodeWait = 2 * time.Minute
	}
	mux := http.NewServeMux()
	httpapi.Register(mux, rly, log)
	mux.Handle("/mcp", mcpserver.Handler(mcpserver.NewServer(rly, version, log, tel.Tracer("agentrelay/mcp"), runCodeWait), log))
	var routes http.Handler = mux
	if cfg.AuthToken.IsSet() {
		routes = httpserver.Bearer(cfg.AuthToken.Reveal(), routes)
	}
	return otelhttp.NewHandler(httpapi.Middleware(log)(httpserver.Guard(cfg.Hosts(), routes)), "http",
		otelhttp.WithTracerProvider(tel.Provider), otelhttp.WithPropagators(telemetry.Propagator),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return r.Method + " " + r.URL.Path }))
}

// applySecrets fills the Claude API key and the auth token from Secrets
// Manager, for the ones the environment left unset; client is used only
// when cfg names a secret.
func applySecrets(ctx context.Context, cfg *config.Config, client secrets.API) error {
	if cfg.SecretARN != "" {
		values, err := secrets.Load(ctx, client, cfg.SecretARN)
		if err != nil {
			return err
		}
		if !cfg.AnthropicKey.IsSet() {
			cfg.AnthropicKey = values.AnthropicKey
		}
		if !cfg.AuthToken.IsSet() {
			cfg.AuthToken = values.AuthToken
		}
	}
	if cfg.Mode == config.ModeLambdaHTTP && len(cfg.AuthToken.Reveal()) < 16 {
		return errors.New("lambda-http: no auth token of at least 16 characters (auth_token in the secret): the URL is public")
	}
	return nil
}

// traceOptions signs the export with the AWS credentials when traces go to
// X-Ray's OTLP endpoint, and names the log group X-Ray writes them to.
func traceOptions(cfg config.Config, awsCfg aws.Config) []otlptracehttp.Option {
	if !cfg.TracesToXRay() {
		return nil
	}
	opts := []otlptracehttp.Option{otlptracehttp.WithHTTPClient(&http.Client{
		Transport: telemetry.SigV4{Credentials: awsCfg.Credentials, Region: awsCfg.Region, Service: "xray"},
		Timeout:   10 * time.Second,
	})}
	if cfg.XRayLogGroup != "" {
		opts = append(opts, otlptracehttp.WithHeaders(map[string]string{
			"x-aws-log-group": cfg.XRayLogGroup, "x-aws-log-stream": cfg.ServiceName + "-" + cfg.Mode,
		}))
	}
	return opts
}

// newRunner picks the sandbox: docker on this machine, or Fargate.
func newRunner(cfg config.Config, awsCfg aws.Config) (sandbox.Runner, error) {
	if cfg.Sandbox != "ecs" {
		return docker.Runner{}, nil
	}
	runner, err := ecsrunner.New(ecsrunner.Options{
		ECS: ecs.NewFromConfig(awsCfg), Logs: cloudwatchlogs.NewFromConfig(awsCfg),
		Cluster: cfg.ECS.Cluster, Subnets: cfg.ECS.Subnets, SecurityGroup: cfg.ECS.SecurityGroup, LogGroup: cfg.ECS.LogGroup,
		TaskDefinitions: map[sandbox.Language]string{sandbox.Python: cfg.ECS.TaskPython, sandbox.Node: cfg.ECS.TaskNode},
	})
	if err != nil {
		return nil, fmt.Errorf("fargate sandbox: %w", err)
	}
	return runner, nil
}
