package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paradisehuman/relayq/internal/backoff"
	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/store"
	"github.com/paradisehuman/relayq/internal/store/memory"
)

func testConfig() Config {
	return Config{
		Node:            "test",
		Concurrency:     4,
		PollInterval:    5 * time.Millisecond,
		Lease:           time.Second,
		ReapInterval:    10 * time.Millisecond,
		Retention:       time.Hour,
		DrainTimeout:    2 * time.Second,
		CancelGrace:     500 * time.Millisecond,
		SettleRetryWait: time.Millisecond,
		Backoff:         backoff.Policy{Base: time.Millisecond, Max: 5 * time.Millisecond},
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

// start runs a pool and returns a function that shuts it down.
func start(t *testing.T, s store.Store, cfg Config, h Handler) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- New(s, Handlers{"a": h}, cfg).Run(ctx) }()
	var stopped bool
	stop = func() error {
		if stopped {
			return nil
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("pool did not stop")
			return nil
		}
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

func enqueue(t *testing.T, s store.Store, mod func(*job.Spec)) int64 {
	t.Helper()
	spec := job.Spec{Type: "a", MaxAttempts: 3, Timeout: 5 * time.Second}
	if mod != nil {
		mod(&spec)
	}
	j, _, err := s.Enqueue(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	return j.ID
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func receive(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitState(t *testing.T, s store.Store, id int64, want job.State) job.Job {
	t.Helper()
	var j job.Job
	waitFor(t, "job to be "+string(want), func() bool {
		var err error
		if j, err = s.Get(context.Background(), id); err != nil {
			t.Fatal(err)
		}
		return j.State == want
	})
	return j
}

func TestSuccessfulJobIsCompleted(t *testing.T) {
	t.Parallel()
	s := memory.New()
	start(t, s, testConfig(), func(context.Context, job.Job) error { return nil })
	if j := waitState(t, s, enqueue(t, s, nil), job.Succeeded); j.Attempt != 1 || j.Worker != "test" {
		t.Fatalf("unexpected job: %+v", j)
	}
}

func TestFailingJobIsRetriedUntilItSucceeds(t *testing.T) {
	t.Parallel()
	s := memory.New()
	start(t, s, testConfig(), func(_ context.Context, j job.Job) error {
		if j.Attempt < 3 {
			return errors.New("flaky")
		}
		return nil
	})
	if j := waitState(t, s, enqueue(t, s, nil), job.Succeeded); j.Attempt != 3 {
		t.Fatalf("succeeded on attempt %d, want 3", j.Attempt)
	}
}

func TestJobOutOfAttemptsIsBuried(t *testing.T) {
	t.Parallel()
	s := memory.New()
	start(t, s, testConfig(), func(context.Context, job.Job) error { return errors.New("always broken") })
	if j := waitState(t, s, enqueue(t, s, nil), job.Dead); j.Attempt != 3 || j.LastError != "always broken" {
		t.Fatalf("unexpected job: %+v", j)
	}
}

func TestPermanentErrorSkipsRetries(t *testing.T) {
	t.Parallel()
	s := memory.New()
	start(t, s, testConfig(), func(context.Context, job.Job) error { return Permanent(errors.New("bad payload")) })
	if j := waitState(t, s, enqueue(t, s, nil), job.Dead); j.Attempt != 1 || j.LastError != "bad payload" {
		t.Fatalf("unexpected job: %+v", j)
	}
}

func TestPanicIsAFailedAttempt(t *testing.T) {
	t.Parallel()
	s := memory.New()
	start(t, s, testConfig(), func(_ context.Context, j job.Job) error {
		if j.Attempt == 1 {
			panic("kaboom")
		}
		return nil
	})
	if j := waitState(t, s, enqueue(t, s, nil), job.Succeeded); !strings.Contains(j.LastError, "kaboom") {
		t.Fatalf("panic not recorded: %+v", j)
	}
}

func TestTimeoutCancelsTheHandler(t *testing.T) {
	t.Parallel()
	s := memory.New()
	start(t, s, testConfig(), func(ctx context.Context, _ job.Job) error {
		<-ctx.Done()
		return ctx.Err()
	})
	id := enqueue(t, s, func(sp *job.Spec) { sp.Timeout = 20 * time.Millisecond; sp.MaxAttempts = 1 })
	if j := waitState(t, s, id, job.Dead); !strings.Contains(j.LastError, "timed out after 20ms") {
		t.Fatalf("last error = %q", j.LastError)
	}
}

func TestConcurrencyIsBoundedAndFullyUsed(t *testing.T) {
	t.Parallel()
	s := memory.New()
	var running, peak atomic.Int64
	for range 40 {
		enqueue(t, s, nil)
	}
	start(t, s, testConfig(), func(context.Context, job.Job) error {
		n := running.Add(1)
		defer running.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		time.Sleep(5 * time.Millisecond)
		return nil
	})
	waitFor(t, "all jobs to finish", func() bool {
		st, _ := s.Stats(context.Background())
		return st.Succeeded == 40
	})
	if peak.Load() != 4 {
		t.Fatalf("peak concurrency %d, want 4", peak.Load())
	}
}

func TestHeartbeatKeepsALongJobLeased(t *testing.T) {
	t.Parallel()
	s := memory.New()
	cfg := testConfig()
	cfg.Lease = 90 * time.Millisecond
	var runs atomic.Int64
	start(t, s, cfg, func(context.Context, job.Job) error {
		runs.Add(1)
		time.Sleep(400 * time.Millisecond)
		return nil
	})
	waitState(t, s, enqueue(t, s, nil), job.Succeeded)
	if runs.Load() != 1 {
		t.Fatalf("job ran %d times, want 1", runs.Load())
	}
}

func TestHandlerThatIgnoresItsTimeoutLosesTheJob(t *testing.T) {
	t.Parallel()
	s := memory.New()
	cfg := testConfig()
	cfg.Lease = 60 * time.Millisecond
	block := make(chan struct{})
	defer close(block)
	start(t, s, cfg, func(_ context.Context, j job.Job) error {
		if j.Attempt == 1 {
			<-block // deaf to ctx
		}
		return nil
	})
	id := enqueue(t, s, func(sp *job.Spec) { sp.Timeout = 20 * time.Millisecond })
	if j := waitState(t, s, id, job.Succeeded); j.Attempt != 2 {
		t.Fatalf("succeeded on attempt %d, want 2", j.Attempt)
	}
}

// faultyStore overrides single operations of a real store.
type faultyStore struct {
	store.Store
	claim    func(context.Context, store.ClaimParams) ([]job.Job, error)
	extend   func() error
	complete func() error
}

func (f *faultyStore) Claim(ctx context.Context, p store.ClaimParams) ([]job.Job, error) {
	if f.claim != nil {
		return f.claim(ctx, p)
	}
	return f.Store.Claim(ctx, p)
}

func (f *faultyStore) Extend(ctx context.Context, r store.Ref, d time.Duration) error {
	if f.extend != nil {
		return f.extend()
	}
	return f.Store.Extend(ctx, r, d)
}

func (f *faultyStore) Complete(ctx context.Context, r store.Ref) error {
	if f.complete != nil {
		if err := f.complete(); err != nil {
			return err
		}
	}
	return f.Store.Complete(ctx, r)
}

func TestLosingTheLeaseCancelsTheHandler(t *testing.T) {
	t.Parallel()
	for name, extendErr := range map[string]error{
		"taken by another node": store.ErrLeaseLost,
		"store unreachable":     errors.New("connection refused"),
	} {
		t.Run(name, func(t *testing.T) {
			s := &faultyStore{Store: memory.New(), extend: func() error { return extendErr }}
			cfg := testConfig()
			cfg.Lease = 60 * time.Millisecond
			cause := make(chan error, 10)
			start(t, s, cfg, func(ctx context.Context, _ job.Job) error {
				<-ctx.Done()
				cause <- context.Cause(ctx)
				return ctx.Err()
			})
			enqueue(t, s, nil)
			select {
			case err := <-cause:
				if !errors.Is(err, store.ErrLeaseLost) {
					t.Fatalf("cause = %v, want lease lost", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("handler kept running without a lease")
			}
		})
	}
}

func TestTransientStoreErrorDoesNotLoseAResult(t *testing.T) {
	t.Parallel()
	var calls, runs atomic.Int64
	s := &faultyStore{Store: memory.New(), complete: func() error {
		if calls.Add(1) < 3 {
			return errors.New("connection reset")
		}
		return nil
	}}
	start(t, s, testConfig(), func(context.Context, job.Job) error { runs.Add(1); return nil })
	waitState(t, s, enqueue(t, s, nil), job.Succeeded)
	if runs.Load() != 1 {
		t.Fatalf("job ran %d times, want 1", runs.Load())
	}
}

func TestShutdownWaitsForRunningJobs(t *testing.T) {
	t.Parallel()
	s := memory.New()
	started := make(chan struct{})
	stop := start(t, s, testConfig(), func(context.Context, job.Job) error {
		close(started)
		time.Sleep(100 * time.Millisecond)
		return nil
	})
	id := enqueue(t, s, nil)
	receive(t, started, "handler to start")
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if j, _ := s.Get(context.Background(), id); j.State != job.Succeeded {
		t.Fatalf("job is %s after shutdown, want succeeded", j.State)
	}
}

func TestShutdownReleasesJobsThatOutlastTheDrain(t *testing.T) {
	t.Parallel()
	s := memory.New()
	cfg := testConfig()
	cfg.DrainTimeout = 30 * time.Millisecond
	started := make(chan struct{})
	stop := start(t, s, cfg, func(ctx context.Context, _ job.Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	id := enqueue(t, s, nil)
	receive(t, started, "handler to start")
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if j, _ := s.Get(context.Background(), id); j.State != job.Pending || j.Attempt != 0 {
		t.Fatalf("job not handed back: %+v", j)
	}
}

func TestShutdownGivesUpOnDeafHandlers(t *testing.T) {
	t.Parallel()
	s := memory.New()
	cfg := testConfig()
	cfg.DrainTimeout, cfg.CancelGrace = 10*time.Millisecond, 10*time.Millisecond
	started, block := make(chan struct{}), make(chan struct{})
	defer close(block)
	stop := start(t, s, cfg, func(context.Context, job.Job) error {
		close(started)
		<-block
		return nil
	})
	enqueue(t, s, nil)
	receive(t, started, "handler to start")
	if err := stop(); err == nil {
		t.Fatal("want an error naming the abandoned job")
	}
}

// If shutdown aborted a claim in flight, the store could commit it with nobody
// left to run the jobs.
func TestShutdownDoesNotAbandonAClaimInFlight(t *testing.T) {
	t.Parallel()
	mem := memory.New()
	claiming, proceed := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	s := &faultyStore{Store: mem}
	s.claim = func(ctx context.Context, p store.ClaimParams) ([]job.Job, error) {
		jobs, err := mem.Claim(ctx, p)
		if len(jobs) > 0 && once.CompareAndSwap(false, true) {
			close(claiming)
			<-proceed
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		return jobs, err
	}
	stop := start(t, s, testConfig(), func(context.Context, job.Job) error { return nil })
	id := enqueue(t, mem, nil)
	receive(t, claiming, "claim to start")
	time.AfterFunc(50*time.Millisecond, func() { close(proceed) })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if j, _ := mem.Get(context.Background(), id); j.State != job.Succeeded {
		t.Fatalf("job is %s, want succeeded", j.State)
	}
}
