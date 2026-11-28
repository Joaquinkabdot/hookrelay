package config

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadDefaults(t *testing.T) {
	c, err := Load(nil, env(nil), io.Discard)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Addr != ":8080" || c.Store != "sqlite" || c.Workers != 16 || c.MaxAttempts != 12 ||
		c.BackoffBase != 10*time.Second || c.LogLevel != slog.LevelInfo || c.APIToken != "" {
		t.Fatalf("defaults = %+v", c)
	}
}

func TestLoadPrecedence(t *testing.T) {
	c, err := Load(
		[]string{"-workers=4", "-log-level=debug"},
		env(map[string]string{
			"HOOKRELAY_WORKERS":      "32", // overridden by the flag
			"HOOKRELAY_MAX_ATTEMPTS": "5",
			"HOOKRELAY_BACKOFF_BASE": "1s",
			"HOOKRELAY_API_TOKEN":    "tok",
			"HOOKRELAY_STORE":        "memory",
		}),
		io.Discard,
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Workers != 4 || c.MaxAttempts != 5 || c.BackoffBase != time.Second || c.APIToken != "tok" ||
		c.Store != "memory" || c.LogLevel != slog.LevelDebug {
		t.Fatalf("config = %+v", c)
	}
}

func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		env     map[string]string
		wantErr string
	}{
		{"bad env duration", nil, map[string]string{"HOOKRELAY_POLL_INTERVAL": "soon"}, "HOOKRELAY_POLL_INTERVAL"},
		{"bad env int", nil, map[string]string{"HOOKRELAY_WORKERS": "many"}, "HOOKRELAY_WORKERS"},
		{"unknown flag", []string{"-nope"}, nil, "not defined"},
		{"bad store", []string{"-store=postgres"}, nil, "store must be"},
		{"lease too short", []string{"-lease-duration=5s", "-request-timeout=10s"}, nil, "lease-duration"},
		{"backoff max below base", []string{"-backoff-base=1m", "-backoff-max=1s"}, nil, "backoff-max"},
		{"zero workers", []string{"-workers=0"}, nil, "workers"},
		{"bad log level", []string{"-log-level=loud"}, nil, "log-level"},
		{"several problems reported together", []string{"-workers=0", "-max-attempts=0"}, nil, "max-attempts"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(tt.args, env(tt.env), io.Discard)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("err = %v, want it to mention %q", err, tt.wantErr)
			}
		})
	}
}

func TestEnvName(t *testing.T) {
	if got := EnvName("default-max-in-flight"); got != "HOOKRELAY_DEFAULT_MAX_IN_FLIGHT" {
		t.Fatalf("EnvName = %q", got)
	}
}
