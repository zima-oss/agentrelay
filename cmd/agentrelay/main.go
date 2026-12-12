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

	"github.com/zima-oss/agentrelay/internal/config"
	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/httpapi"
	"github.com/zima-oss/agentrelay/internal/httpserver"
	"github.com/zima-oss/agentrelay/internal/mcpserver"
	"github.com/zima-oss/agentrelay/internal/relay"
	"github.com/zima-oss/agentrelay/internal/sandbox/docker"
	"github.com/zima-oss/agentrelay/internal/tools"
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

	store, err := openStore(cfg, log)
	if err != nil {
		return err
	}
	// defer runs in reverse order: the store is closed last, after the
	// server stopped and running tasks finished (see below).
	defer func() {
		// Join, so a failed close is reported next to any earlier error.
		runErr = errors.Join(runErr, store.Close())
	}()

	// run_code runs in throwaway docker containers (internal/sandbox/docker).
	// Without docker the server still starts; run_code calls then fail with
	// the reason, recorded in the task like any failed call.
	reg, err := tools.NewRegistry(append(tools.Builtins(), tools.RunCode(docker.Runner{}))...)
	if err != nil {
		return err
	}
	rly, err := relay.New(relay.Options{
		Store: store, Tools: reg,
		MaxParallel: cfg.MaxParallel, TaskTimeout: cfg.TaskTimeout, Logger: log,
	})
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	httpapi.Register(mux, rly, log)
	mux.Handle("/mcp", mcpserver.Handler(mcpserver.NewServer(rly, version, log), log))

	// Listen first, serve second: we know the real address (useful with
	// port 0 in tests) and a "port in use" error comes back right here.
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	srv := &http.Server{
		// Guard first refuses unknown Host names (DNS rebinding) and cross-origin
		// browser writes; Middleware outside it logs those refusals too.
		Handler: httpapi.Middleware(log)(httpserver.Guard(cfg.Hosts(), mux)),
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
		"data_file", cfg.DataFile, "max_parallel", cfg.MaxParallel)
	if ready != nil {
		ready(listener.Addr())
	}

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err) // the server died on its own
	case <-ctx.Done():
		log.InfoContext(ctx, "shutting down", "timeout", cfg.ShutdownTimeout.String())
	}

	// Graceful shutdown, in order:
	// 1. srv.Shutdown: stop accepting connections, wait (up to
	//    ShutdownTimeout) for in-flight requests. submit_task runs its task
	//    inside the request, so this is also "let running tasks finish".
	// 2. rly.Shutdown: interrupt whatever still runs after the grace period.
	//    Interrupted calls stay open in the log and resume on next start.
	// 3. store.Close (deferred above), when nobody writes any more.
	// Fresh contexts: ctx is already cancelled, we need new deadlines.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	var errs []error
	if err := srv.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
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

func openStore(cfg config.Config, log *slog.Logger) (eventstore.Store, error) {
	if cfg.DataFile == "" {
		log.Warn("event store is in memory: tasks are lost on restart")
		return eventstore.NewMemory(), nil
	}
	file, err := eventstore.OpenFile(cfg.DataFile, eventstore.FileOptions{Logger: log})
	if err != nil {
		return nil, err
	}
	return file, nil
}
