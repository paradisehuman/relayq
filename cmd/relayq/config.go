package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"
)

type config struct {
	addr         string
	databaseURL  string
	node         string
	concurrency  int
	poll         time.Duration
	lease        time.Duration
	drain        time.Duration
	retention    time.Duration
	maxAttempts  int
	jobTimeout   time.Duration
	backoffBase  time.Duration
	backoffMax   time.Duration
	webhookHosts []string
	logLevel     slog.Level
	version      bool
}

// parseConfig reads flags. Each flag can also be set by an environment variable:
// -database-url becomes RELAYQ_DATABASE_URL. Flags win.
func parseConfig(args []string, getenv func(string) string, out io.Writer) (config, error) {
	var c config
	var hosts string
	fs := flag.NewFlagSet("relayq", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.StringVar(&c.addr, "addr", "127.0.0.1:8080", "HTTP listen `address`; there is no authentication, so expose it with care")
	fs.StringVar(&c.databaseURL, "database-url", "", "Postgres `url`; empty keeps jobs in memory and loses them on exit")
	fs.StringVar(&c.node, "node", defaultNode(), "`name` of this node, shown on the jobs it runs")
	fs.IntVar(&c.concurrency, "concurrency", 10, "jobs to run at once; 0 serves only the API")
	fs.DurationVar(&c.poll, "poll-interval", 200*time.Millisecond, "how often to look for work when idle")
	fs.DurationVar(&c.lease, "lease", 30*time.Second, "how long a silent worker keeps its jobs")
	fs.DurationVar(&c.drain, "drain-timeout", 25*time.Second, "how long running jobs may finish on shutdown")
	fs.DurationVar(&c.retention, "retention", 24*time.Hour, "how long to keep succeeded jobs")
	fs.IntVar(&c.maxAttempts, "max-attempts", 5, "default attempts per job")
	fs.DurationVar(&c.jobTimeout, "job-timeout", 30*time.Second, "default timeout per attempt")
	fs.DurationVar(&c.backoffBase, "backoff-base", time.Second, "longest wait before the first retry; doubles for each one after")
	fs.DurationVar(&c.backoffMax, "backoff-max", 5*time.Minute, "longest wait before any retry")
	fs.StringVar(&hosts, "webhook-hosts", "", "comma-separated `hosts` webhook jobs may call; empty disables them")
	fs.TextVar(&c.logLevel, "log-level", slog.LevelInfo, "debug, info, warn or error")
	fs.BoolVar(&c.version, "version", false, "print the version and exit")

	var envErr error
	fs.VisitAll(func(f *flag.Flag) {
		key := "RELAYQ_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v := getenv(key); v != "" {
			if err := fs.Set(f.Name, v); err != nil {
				envErr = errors.Join(envErr, fmt.Errorf("%s: %w", key, err))
			}
		}
	})
	if envErr != nil {
		return c, envErr
	}
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() > 0 {
		return c, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	for _, h := range strings.Split(hosts, ",") {
		if h = strings.TrimSpace(h); h != "" {
			c.webhookHosts = append(c.webhookHosts, h)
		}
	}

	if c.concurrency < 0 {
		return c, errors.New("-concurrency must not be negative")
	}
	if c.maxAttempts < 1 {
		return c, errors.New("-max-attempts must be at least 1")
	}
	for name, d := range map[string]time.Duration{
		"poll-interval": c.poll, "lease": c.lease, "drain-timeout": c.drain, "retention": c.retention,
		"job-timeout": c.jobTimeout, "backoff-base": c.backoffBase, "backoff-max": c.backoffMax,
	} {
		if d < time.Millisecond {
			return c, fmt.Errorf("-%s must be at least 1ms", name)
		}
	}
	return c, nil
}

func defaultNode() string {
	host, err := os.Hostname()
	if err != nil {
		host = "node"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}
