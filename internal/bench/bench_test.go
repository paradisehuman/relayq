// Package bench holds end-to-end benchmarks and the experiments behind the
// design decisions in the README.
//
//	RELAYQ_TEST_DATABASE_URL=postgres://... go test -bench . -benchtime 10000x ./internal/bench
package bench

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paradisehuman/relayq/internal/api"
	"github.com/paradisehuman/relayq/internal/backoff"
	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/store"
	"github.com/paradisehuman/relayq/internal/store/memory"
	"github.com/paradisehuman/relayq/internal/store/postgres"
	"github.com/paradisehuman/relayq/internal/store/postgres/pgtest"
	"github.com/paradisehuman/relayq/internal/worker"
)

const conns = 20

func pgURL(b *testing.B, conns int) string {
	return fmt.Sprintf("%s&pool_max_conns=%d", pgtest.URL(b), conns)
}

func openPG(b *testing.B, url string) *postgres.Store {
	b.Helper()
	s, err := postgres.Open(context.Background(), url)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(s.Close)
	return s
}

// rawPool connects to a database that already has relayq's schema.
func rawPool(b *testing.B, conns int) *pgxpool.Pool {
	b.Helper()
	url := pgURL(b, conns)
	openPG(b, url)
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(pool.Close)
	return pool
}

func fill(b *testing.B, db interface {
	Exec(context.Context, string, ...any) error
}, n int) {
	b.Helper()
	if err := db.Exec(context.Background(), `INSERT INTO jobs (type, payload, max_attempts, timeout_ms, run_at)
		SELECT 'echo', '{"n":1}', 5, 30000, now() FROM generate_series(1, $1)`, n); err != nil {
		b.Fatal(err)
	}
	if err := db.Exec(context.Background(), "VACUUM ANALYZE jobs"); err != nil {
		b.Fatal(err)
	}
}

type execer struct{ *pgxpool.Pool }

func (e execer) Exec(ctx context.Context, sql string, args ...any) error {
	_, err := e.Pool.Exec(ctx, sql, args...)
	return err
}

func perSecond(b *testing.B, n int, unit string) {
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), unit)
	b.ReportMetric(0, "ns/op")
}

type observer struct {
	started  func(job.Job)
	finished func()
}

func (o observer) JobStarted(j job.Job) {
	if o.started != nil {
		o.started(j)
	}
}
func (o observer) JobFinished(job.Job, worker.Outcome, time.Duration) {
	if o.finished != nil {
		o.finished()
	}
}
func (observer) JobsReaped(store.Reaped) {}

func startPool(b *testing.B, s store.Store, workers int, o observer) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	p := worker.New(s, worker.Handlers{"echo": func(context.Context, job.Job) error { return nil }}, worker.Config{
		Node: "bench", Concurrency: workers, PollInterval: 200 * time.Millisecond, Lease: 30 * time.Second,
		ReapInterval: 10 * time.Second, Retention: time.Hour, DrainTimeout: 10 * time.Second, CancelGrace: time.Second,
		SettleRetryWait: 100 * time.Millisecond, Backoff: backoff.Policy{Base: time.Second, Max: time.Minute},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Observer: o,
	})
	done := make(chan struct{})
	go func() { _ = p.Run(ctx); close(done) }()
	return func() { cancel(); <-done }
}

// BenchmarkDrain measures how fast nodes work off a backlog of empty jobs:
// claim, run, record the result.
func BenchmarkDrain(b *testing.B) {
	drain := func(b *testing.B, workers int, stores ...store.Store) {
		var left atomic.Int64
		left.Store(int64(b.N))
		done := make(chan struct{})
		o := observer{finished: func() {
			if left.Add(-1) == 0 {
				close(done)
			}
		}}
		b.ResetTimer()
		for _, s := range stores {
			defer startPool(b, s, workers, o)()
		}
		<-done
		b.StopTimer()
		perSecond(b, b.N, "jobs/s")
	}
	for _, workers := range []int{10, 100} {
		b.Run(fmt.Sprintf("memory/workers=%d", workers), func(b *testing.B) {
			s := memory.New()
			for range b.N {
				_, _, _ = s.Enqueue(context.Background(), job.Spec{Type: "echo", MaxAttempts: 5, Timeout: time.Minute})
			}
			drain(b, workers, s)
		})
	}
	for _, c := range []struct{ nodes, workers int }{{1, 1}, {1, 10}, {1, 50}, {3, 50}} {
		b.Run(fmt.Sprintf("postgres/nodes=%d/workers=%d", c.nodes, c.workers), func(b *testing.B) {
			url := pgURL(b, conns)
			var stores []store.Store
			for range c.nodes {
				stores = append(stores, openPG(b, url))
			}
			pool, err := pgxpool.New(context.Background(), url)
			if err != nil {
				b.Fatal(err)
			}
			defer pool.Close()
			fill(b, execer{pool}, b.N)
			drain(b, c.workers, stores...)
		})
	}
}

// BenchmarkEnqueueHTTP measures the whole request path with 50 clients.
func BenchmarkEnqueueHTTP(b *testing.B) {
	run := func(b *testing.B, s store.Store) {
		srv := httptest.NewServer(api.New(api.Config{Store: s, Types: []string{"echo"}, DefaultMaxAttempts: 5, DefaultTimeout: time.Minute}))
		defer srv.Close()
		client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 50, MaxConnsPerHost: 50}}
		took := make([]time.Duration, b.N)
		b.ResetTimer()
		parallel(b, 50, func(i int) error {
			start := time.Now()
			resp, err := client.Post(srv.URL+"/v1/jobs", "application/json", strings.NewReader(`{"type":"echo","payload":{"n":1}}`))
			if err != nil {
				return err
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 201 {
				return fmt.Errorf("status %d", resp.StatusCode)
			}
			took[i] = time.Since(start)
			return nil
		})
		b.StopTimer()
		perSecond(b, b.N, "jobs/s")
		percentiles(b, took)
	}
	b.Run("memory", func(b *testing.B) { run(b, memory.New()) })
	b.Run("postgres", func(b *testing.B) { run(b, openPG(b, pgURL(b, conns))) })
}

// BenchmarkPickup measures the time from enqueueing on an otherwise idle queue
// to a worker starting the job. Run it with a small -benchtime such as 100x.
func BenchmarkPickup(b *testing.B) {
	run := func(b *testing.B, enqueue, work store.Store) {
		started := make(chan struct{})
		defer startPool(b, work, 10, observer{started: func(job.Job) { started <- struct{}{} }})()
		took := make([]time.Duration, b.N)
		for i := range took {
			time.Sleep(time.Duration(i*37%100) * time.Millisecond) // vary the phase against the poll timer
			start := time.Now()
			if _, _, err := enqueue.Enqueue(context.Background(), job.Spec{Type: "echo", MaxAttempts: 1, Timeout: time.Minute}); err != nil {
				b.Fatal(err)
			}
			<-started
			took[i] = time.Since(start)
		}
		b.ReportMetric(0, "ns/op")
		percentiles(b, took)
	}
	b.Run("postgres/same-node", func(b *testing.B) {
		s := openPG(b, pgURL(b, conns))
		run(b, s, s)
	})
	b.Run("postgres/other-node", func(b *testing.B) {
		url := pgURL(b, conns)
		run(b, openPG(b, url), openPG(b, url))
	})
}

func percentiles(b *testing.B, took []time.Duration) {
	slices.Sort(took)
	at := func(p float64) float64 { return float64(took[int(p*float64(len(took)-1))].Microseconds()) / 1000 }
	b.ReportMetric(at(0.50), "p50-ms")
	b.ReportMetric(at(0.99), "p99-ms")
}

// parallel calls fn(0..b.N-1) from n goroutines.
func parallel(b *testing.B, n int, fn func(i int) error) {
	var next atomic.Int64
	errs := make(chan error, n)
	for range n {
		go func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= b.N {
					errs <- nil
					return
				}
				if err := fn(i); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for range n {
		if err := <-errs; err != nil {
			b.Fatal(err)
		}
	}
}
