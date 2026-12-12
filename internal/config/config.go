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
	// AllowedHosts are more host names clients use (AGENTRELAY_ALLOWED_HOSTS, comma-separated).
	// See Hosts: a request naming any other host is refused.
	AllowedHosts []string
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
		if host == "" || strings.ContainsAny(host, ":/@ \t") {
			return nil, errors.New("want host names separated by commas, with no port, scheme or path")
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
