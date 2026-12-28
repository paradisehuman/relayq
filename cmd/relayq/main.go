// Command relayq is a distributed job queue: an HTTP API and a worker pool in
// one binary. Run several against the same Postgres database to scale out.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/paradisehuman/relayq/internal/api"
	"github.com/paradisehuman/relayq/internal/backoff"
	"github.com/paradisehuman/relayq/internal/handlers"
	"github.com/paradisehuman/relayq/internal/metrics"
	"github.com/paradisehuman/relayq/internal/store"
	"github.com/paradisehuman/relayq/internal/store/memory"
	"github.com/paradisehuman/relayq/internal/store/postgres"
	"github.com/paradisehuman/relayq/internal/worker"
)

const cancelGrace = 3 * time.Second

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayq:", err)
		os.Exit(2)
	}
	if cfg.version {
		fmt.Println(version())
		return
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.logLevel}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// Restore the default behaviour once shutdown starts, so that a second
	// signal kills the process.
	context.AfterFunc(ctx, stop)
	if err := serve(ctx, cfg, log, func(net.Addr) {}); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

// serve runs a node until ctx is cancelled and then shuts it down gracefully.
// It calls listening once the API accepts connections.
func serve(ctx context.Context, cfg config, log *slog.Logger, listening func(net.Addr)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	st, err := openStore(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer st.Close()

	stats := store.NewStatsCache(st, time.Second)
	mtr := metrics.New(stats)
	jobTypes := handlers.Builtin(cfg.webhookHosts)
	a := api.New(api.Config{
		Store:              st,
		Types:              jobTypes.Types(),
		DefaultMaxAttempts: cfg.maxAttempts,
		DefaultTimeout:     cfg.jobTimeout,
		Stats:              stats,
		OnEnqueue:          mtr.JobEnqueued,
		Metrics:            mtr.Handler(),
		Logger:             log,
	})
	srv := &http.Server{
		Handler:           a,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	ln, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return err
	}
	httpDone := make(chan error, 1)
	go func() {
		httpDone <- srv.Serve(ln)
		cancel() // a node without its API should not linger
	}()
	log.Info("listening", "addr", ln.Addr(), "node", cfg.node, "version", version())
	listening(ln.Addr())
	context.AfterFunc(ctx, a.Drain)

	// The API stays up while jobs drain, so load balancers see /readyz fail and
	// metrics cover the shutdown.
	var poolErr error
	if cfg.concurrency > 0 {
		pool := worker.New(st, jobTypes, worker.Config{
			Node:            cfg.node,
			Concurrency:     cfg.concurrency,
			PollInterval:    cfg.poll,
			Lease:           cfg.lease,
			ReapInterval:    max(cfg.lease/3, 10*time.Millisecond),
			Retention:       cfg.retention,
			DrainTimeout:    cfg.drain,
			CancelGrace:     cancelGrace,
			SettleRetryWait: 100 * time.Millisecond,
			Backoff:         backoff.Policy{Base: cfg.backoffBase, Max: cfg.backoffMax},
			Logger:          log,
			Observer:        mtr,
		})
		mtr.WatchWorkers(pool.Busy, cfg.concurrency)
		poolErr = pool.Run(ctx)
	}
	<-ctx.Done()

	shutdownCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	shutdownErr := srv.Shutdown(shutdownCtx)
	serveErr := <-httpDone
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	log.Info("stopped")
	return errors.Join(poolErr, shutdownErr, serveErr)
}

func openStore(ctx context.Context, cfg config, log *slog.Logger) (store.Store, error) {
	if cfg.databaseURL == "" {
		log.Warn("no -database-url: jobs are kept in memory and lost on exit")
		return memory.New(), nil
	}
	return postgres.Open(ctx, cfg.databaseURL)
}

// buildVersion is set by the linker for release builds.
var buildVersion string

func version() string {
	if buildVersion != "" {
		return buildVersion
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "unknown"
}
