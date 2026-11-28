// Package config loads hookrelay's configuration from flags and
// HOOKRELAY_* environment variables.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"
)

// Config is the complete service configuration.
type Config struct {
	Addr               string
	Store              string // "sqlite" or "memory"
	DBPath             string
	Workers            int
	MaxAttempts        int
	BackoffBase        time.Duration
	BackoffMax         time.Duration
	RequestTimeout     time.Duration
	LeaseDuration      time.Duration
	PollInterval       time.Duration
	DefaultMaxInFlight int
	MaxBodyBytes       int64
	APIToken           string
	LogLevel           slog.Level
	LogFormat          string // "json" or "text"
	ShutdownTimeout    time.Duration
}

// EnvPrefix prefixes the environment variable of every flag: the flag
// -max-attempts is read from HOOKRELAY_MAX_ATTEMPTS.
const EnvPrefix = "HOOKRELAY_"

// EnvName returns the environment variable that sets the named flag.
func EnvName(flagName string) string {
	return EnvPrefix + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
}

// Load builds the configuration from defaults, then environment variables,
// then command-line flags (highest precedence), and validates it. Usage and
// flag errors are written to output.
func Load(args []string, getenv func(string) string, output io.Writer) (Config, error) {
	var c Config
	fs := flag.NewFlagSet("hookrelay", flag.ContinueOnError)
	fs.SetOutput(output)
	fs.StringVar(&c.Addr, "addr", ":8080", "HTTP listen address")
	fs.StringVar(&c.Store, "store", "sqlite", "storage backend: sqlite or memory (non-durable)")
	fs.StringVar(&c.DBPath, "db", "hookrelay.db", "SQLite database path")
	fs.IntVar(&c.Workers, "workers", 16, "maximum concurrent delivery requests")
	fs.IntVar(&c.MaxAttempts, "max-attempts", 12, "attempts before a delivery is dead-lettered")
	fs.DurationVar(&c.BackoffBase, "backoff-base", 10*time.Second, "delay after the first failed attempt (doubles each retry)")
	fs.DurationVar(&c.BackoffMax, "backoff-max", 6*time.Hour, "maximum delay between attempts")
	fs.DurationVar(&c.RequestTimeout, "request-timeout", 10*time.Second, "timeout for each delivery request")
	fs.DurationVar(&c.LeaseDuration, "lease-duration", time.Minute, "how long a worker owns a delivery before it can be retried elsewhere")
	fs.DurationVar(&c.PollInterval, "poll-interval", 500*time.Millisecond, "how often to look for due deliveries when idle")
	fs.IntVar(&c.DefaultMaxInFlight, "default-max-in-flight", 4, "per-endpoint concurrency limit when an endpoint does not set one")
	fs.Int64Var(&c.MaxBodyBytes, "max-body-bytes", 256<<10, "maximum API request body size")
	fs.StringVar(&c.APIToken, "api-token", "", "if set, required as 'Authorization: Bearer <token>' on /v1 (prefer the env var)")
	fs.TextVar(&c.LogLevel, "log-level", slog.LevelInfo, "log level: debug, info, warn or error")
	fs.StringVar(&c.LogFormat, "log-format", "json", "log format: json or text")
	fs.DurationVar(&c.ShutdownTimeout, "shutdown-timeout", 30*time.Second, "maximum time to drain in-flight work on shutdown")

	var envErr error
	fs.VisitAll(func(f *flag.Flag) {
		name := EnvName(f.Name)
		if v := getenv(name); v != "" {
			if err := fs.Set(f.Name, v); err != nil {
				envErr = errors.Join(envErr, fmt.Errorf("%s: %w", name, err))
			}
		}
	})
	if envErr != nil {
		return Config{}, envErr
	}
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if err := c.validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func (c Config) validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}
	check(c.Store == "sqlite" || c.Store == "memory", "store must be sqlite or memory, got %q", c.Store)
	check(c.Store != "sqlite" || c.DBPath != "", "db must be set when store is sqlite")
	check(c.Workers >= 1, "workers must be at least 1")
	check(c.MaxAttempts >= 1, "max-attempts must be at least 1")
	check(c.BackoffBase > 0, "backoff-base must be positive")
	check(c.BackoffMax >= c.BackoffBase, "backoff-max must be at least backoff-base")
	check(c.RequestTimeout > 0, "request-timeout must be positive")
	// A lease shorter than a request would let a second worker deliver the
	// same attempt while the first is still waiting for a response.
	check(c.LeaseDuration > c.RequestTimeout, "lease-duration (%s) must exceed request-timeout (%s)", c.LeaseDuration, c.RequestTimeout)
	check(c.PollInterval > 0, "poll-interval must be positive")
	check(c.DefaultMaxInFlight >= 1, "default-max-in-flight must be at least 1")
	check(c.MaxBodyBytes >= 1024, "max-body-bytes must be at least 1024")
	check(c.LogFormat == "json" || c.LogFormat == "text", "log-format must be json or text, got %q", c.LogFormat)
	check(c.ShutdownTimeout > 0, "shutdown-timeout must be positive")
	return errors.Join(errs...)
}
