// Command hookrelay runs the webhook delivery service: the HTTP API and the
// delivery dispatcher in one process.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Joaquinkabdot/hookrelay/internal/api"
	"github.com/Joaquinkabdot/hookrelay/internal/backoff"
	"github.com/Joaquinkabdot/hookrelay/internal/config"
	"github.com/Joaquinkabdot/hookrelay/internal/dispatcher"
	"github.com/Joaquinkabdot/hookrelay/internal/metrics"
	"github.com/Joaquinkabdot/hookrelay/internal/store/memory"
	"github.com/Joaquinkabdot/hookrelay/internal/store/sqlite"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "hookrelay:", err)
		}
		os.Exit(1)
	}
}

// store is everything main needs from a storage backend.
type store interface {
	api.Store
	dispatcher.Store
	io.Closer
}

func openStore(ctx context.Context, cfg config.Config) (store, error) {
	if cfg.Store == "memory" {
		return memory.New(), nil
	}
	return sqlite.Open(ctx, cfg.DBPath)
}

func newLogger(cfg config.Config, w io.Writer) *slog.Logger {
	opts := &slog.HandlerOptions{Level: cfg.LogLevel}
	if cfg.LogFormat == "text" {
		return slog.New(slog.NewTextHandler(w, opts))
	}
	return slog.New(slog.NewJSONHandler(w, opts))
}

// run wires the service together and blocks until ctx is cancelled, then
// shuts down gracefully: stop accepting requests, let in-flight deliveries
// finish and be recorded, close the store.
func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) error {
	cfg, err := config.Load(args, getenv, stderr)
	if err != nil {
		return err
	}
	log := newLogger(cfg, stdout)

	st, err := openStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		if err := st.Close(); err != nil {
			log.Error("close store", "err", err)
		}
	}()

	m := metrics.New()
	disp := dispatcher.New(dispatcher.Config{
		Workers:        cfg.Workers,
		MaxAttempts:    cfg.MaxAttempts,
		RequestTimeout: cfg.RequestTimeout,
		LeaseDuration:  cfg.LeaseDuration,
		PollInterval:   cfg.PollInterval,
		Backoff:        backoff.Policy{Base: cfg.BackoffBase, Max: cfg.BackoffMax},
		UserAgent:      "hookrelay/" + version,
	}, dispatcher.Deps{Store: st, Metrics: m, Logger: log})

	server := api.New(api.Config{
		MaxBodyBytes:       cfg.MaxBodyBytes,
		DefaultMaxInFlight: cfg.DefaultMaxInFlight,
		APIToken:           cfg.APIToken,
	}, api.Deps{Store: st, Metrics: m, Logger: log, OnWork: disp.Notify})

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.Addr, err)
	}
	srv := &http.Server{
		Handler:           server.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	dispCtx, stopDispatcher := context.WithCancel(context.WithoutCancel(ctx))
	defer stopDispatcher()
	dispDone := make(chan error, 1)
	go func() { dispDone <- disp.Run(dispCtx) }()

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("hookrelay started", "version", version, "addr", ln.Addr().String(), "store", cfg.Store, "workers", cfg.Workers)

	var runErr error
	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case err := <-serveErr:
		runErr = fmt.Errorf("http server: %w", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Warn("http shutdown incomplete", "err", err)
	}
	stopDispatcher()
	select {
	case err := <-dispDone:
		if err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("dispatcher: %w", err))
		}
	case <-shutdownCtx.Done():
		log.Warn("dispatcher did not drain before shutdown timeout; unfinished deliveries will be retried after their lease expires")
	}
	log.Info("stopped")
	return runErr
}
