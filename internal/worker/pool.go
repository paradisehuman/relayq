// Package worker runs jobs claimed from a store.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/paradisehuman/relayq/internal/backoff"
	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/store"
)

const (
	storeTimeout   = 5 * time.Second // for a single store operation
	settleAttempts = 5
	maxErrorLen    = 4096
)

var (
	errShutdown = errors.New("node is shutting down")
	errTimeout  = errors.New("timed out")
)

// Outcome is how one attempt at a job ended.
type Outcome string

const (
	Succeeded Outcome = "succeeded"
	Retried   Outcome = "retried"  // failed, will run again
	Buried    Outcome = "dead"     // failed for good
	Released  Outcome = "released" // handed back during shutdown
	Lost      Outcome = "lost"     // result not recorded; the lease will recover the job
)

// Observer is told about the pool's activity. Methods must not block.
type Observer interface {
	JobStarted(j job.Job)
	JobFinished(j job.Job, o Outcome, took time.Duration)
	JobsReaped(r store.Reaped)
}

// Config tunes a Pool. Every duration must be positive.
type Config struct {
	Node         string        // recorded on claimed jobs
	Concurrency  int           // jobs run at once
	PollInterval time.Duration // how often to look for work when idle
	Lease        time.Duration // how long a silent worker keeps a job
	ReapInterval time.Duration // how often to recover expired leases
	Retention    time.Duration // how long to keep succeeded jobs
	DrainTimeout time.Duration // how long running jobs may finish on shutdown
	CancelGrace  time.Duration // how long cancelled jobs may take to return
	// SettleRetryWait is the first wait between attempts to record a result.
	SettleRetryWait time.Duration
	Backoff         backoff.Policy
	Logger          *slog.Logger
	Observer        Observer // optional
}

// Pool claims jobs from a store and runs up to Concurrency of them at once.
type Pool struct {
	store    store.Store
	handlers Handlers
	types    []string
	cfg      Config
	log      *slog.Logger

	slots   chan struct{} // holds one token per running job
	running sync.WaitGroup
	busy    atomic.Int64
}

// New returns a pool that runs the given job types.
func New(s store.Store, h Handlers, cfg Config) *Pool {
	if cfg.Observer == nil {
		cfg.Observer = nopObserver{}
	}
	return &Pool{
		store:    s,
		handlers: h,
		types:    h.Types(),
		cfg:      cfg,
		log:      cfg.Logger,
		slots:    make(chan struct{}, cfg.Concurrency),
	}
}

// Busy returns the number of jobs running now.
func (p *Pool) Busy() int { return int(p.busy.Load()) }

// Run processes jobs until ctx is cancelled and then shuts down in stages: stop
// claiming, let running jobs finish for DrainTimeout, cancel the rest and hand
// them back to the queue. It returns an error if any handler ignored the
// cancellation; those jobs are recovered when their leases expire.
func (p *Pool) Run(ctx context.Context) error {
	// Jobs outlive ctx on purpose: shutdown must not abort them right away.
	jobCtx, cancelJobs := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelJobs(nil)

	var maintenance sync.WaitGroup
	maintenance.Add(2)
	go func() { defer maintenance.Done(); p.every(ctx, p.cfg.ReapInterval, p.reap) }()
	go func() { defer maintenance.Done(); p.every(ctx, max(p.cfg.Retention/10, time.Second), p.prune) }()

	p.dispatch(ctx, jobCtx)
	maintenance.Wait()

	done := make(chan struct{})
	go func() { p.running.Wait(); close(done) }()
	if n := p.Busy(); n > 0 {
		p.log.Info("draining", "running", n, "timeout", p.cfg.DrainTimeout)
	}
	if waitOr(done, p.cfg.DrainTimeout) {
		return nil
	}
	p.log.Warn("drain timed out, cancelling jobs", "running", p.Busy())
	cancelJobs(errShutdown)
	if waitOr(done, p.cfg.CancelGrace) {
		return nil
	}
	return fmt.Errorf("%d job(s) ignored cancellation and were abandoned", p.Busy())
}

// dispatch claims jobs only into free slots, so a claimed job never sits in
// this process waiting while another node could have run it.
func (p *Pool) dispatch(ctx, jobCtx context.Context) {
	for {
		select {
		case p.slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		free := 1 + p.takeFreeSlots()
		jobs := p.claim(ctx, free)
		for range free - len(jobs) {
			<-p.slots
		}
		for _, j := range jobs {
			p.running.Add(1)
			p.busy.Add(1)
			go func() {
				defer func() {
					p.busy.Add(-1)
					<-p.slots
					p.running.Done()
				}()
				p.execute(jobCtx, j)
			}()
		}
		if len(jobs) > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-p.store.Wake():
		case <-time.After(p.cfg.PollInterval):
		}
	}
}

func (p *Pool) takeFreeSlots() (n int) {
	for {
		select {
		case p.slots <- struct{}{}:
			n++
		default:
			return n
		}
	}
}

func (p *Pool) claim(ctx context.Context, limit int) []job.Job {
	if ctx.Err() != nil {
		return nil
	}
	// Not cancelled by shutdown: the store might commit a claim whose reply we
	// then ignore, leaving the jobs stuck until their leases expire.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	jobs, err := p.store.Claim(ctx, store.ClaimParams{
		Worker: p.cfg.Node, Types: p.types, Limit: limit, Lease: p.cfg.Lease,
	})
	if err != nil {
		p.log.Error("claim failed", "err", err)
		return nil
	}
	return jobs
}

func (p *Pool) execute(parent context.Context, j job.Job) {
	p.cfg.Observer.JobStarted(j)
	start := time.Now()

	ctx, cancel := context.WithCancelCause(parent)
	timeoutCtx, stopTimer := context.WithTimeoutCause(ctx, j.Timeout, errTimeout)
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		p.heartbeat(timeoutCtx, j, cancel)
	}()

	err := call(timeoutCtx, p.handlers[j.Type], j)
	cause := context.Cause(timeoutCtx) // why the handler was interrupted, if it was
	stopTimer()
	cancel(nil)
	<-heartbeatDone

	outcome := p.settle(j, err, cause)
	took := time.Since(start)
	p.cfg.Observer.JobFinished(j, outcome, took)
	p.log.Debug("job finished", "id", j.ID, "type", j.Type, "attempt", j.Attempt,
		"outcome", outcome, "took", took, "err", err)
}

// heartbeat keeps the lease alive until ctx is done. It stops at the job's
// timeout as well, so a handler that ignores its context loses the lease and
// the job can run elsewhere.
func (p *Pool) heartbeat(ctx context.Context, j job.Job, cancel context.CancelCauseFunc) {
	interval := p.cfg.Lease / 3
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	renewed := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		sent := time.Now()
		callCtx, done := context.WithTimeout(ctx, interval)
		err := p.store.Extend(callCtx, store.RefOf(j), p.cfg.Lease)
		done()
		switch {
		case err == nil:
			renewed = sent
		case ctx.Err() != nil:
			return
		case errors.Is(err, store.ErrLeaseLost), time.Since(renewed) >= p.cfg.Lease:
			// Another node may own the job now, so stop working on it.
			p.log.Warn("lease lost, cancelling job", "id", j.ID, "err", err)
			cancel(store.ErrLeaseLost)
			return
		default:
			p.log.Warn("heartbeat failed", "id", j.ID, "err", err)
		}
	}
}

// settle records the result of an attempt.
func (p *Pool) settle(j job.Job, err, cause error) Outcome {
	ref := store.RefOf(j)
	var (
		outcome Outcome
		record  func(context.Context) error
	)
	switch {
	case err == nil:
		outcome = Succeeded
		record = func(ctx context.Context) error { return p.store.Complete(ctx, ref) }
	case errors.Is(cause, errShutdown):
		outcome = Released
		record = func(ctx context.Context) error { return p.store.Release(ctx, ref) }
	case IsPermanent(err) || j.Attempt >= j.MaxAttempts:
		outcome = Buried
		record = func(ctx context.Context) error { return p.store.Bury(ctx, ref, describe(j, err, cause)) }
	default:
		outcome = Retried
		delay := p.cfg.Backoff.Delay(j.Attempt)
		record = func(ctx context.Context) error {
			return p.store.Retry(ctx, ref, delay, describe(j, err, cause))
		}
	}

	wait := p.cfg.SettleRetryWait
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
		recordErr := record(ctx)
		cancel()
		if recordErr == nil {
			return outcome
		}
		if errors.Is(recordErr, store.ErrLeaseLost) || attempt == settleAttempts {
			p.log.Error("result not recorded", "id", j.ID, "outcome", outcome, "err", recordErr)
			return Lost
		}
		time.Sleep(wait)
		wait *= 2
	}
}

// describe renders an error for storage. If the handler was interrupted, the
// reason for that says more than the "context canceled" it returned.
func describe(j job.Job, err, cause error) string {
	msg := err.Error()
	switch {
	case errors.Is(cause, errTimeout):
		msg = fmt.Sprintf("timed out after %v: %s", j.Timeout, msg)
	case cause != nil:
		msg = fmt.Sprintf("%v: %s", cause, msg)
	}
	if len(msg) > maxErrorLen {
		msg = msg[:maxErrorLen]
	}
	// Databases reject NUL and invalid UTF-8 in text, and truncation can split a rune.
	return strings.ReplaceAll(strings.ToValidUTF8(msg, "\uFFFD"), "\x00", "")
}

func (p *Pool) every(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			callCtx, cancel := context.WithTimeout(ctx, storeTimeout)
			fn(callCtx)
			cancel()
		}
	}
}

// Every node reaps. The store makes it atomic, so overlapping runs are harmless
// and there is no leader to elect.
func (p *Pool) reap(ctx context.Context) {
	r, err := p.store.ReapExpired(ctx)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			p.log.Error("reap failed", "err", err)
		}
		return
	}
	if r != (store.Reaped{}) {
		p.log.Warn("recovered jobs with expired leases", "retried", r.Retried, "dead", r.Dead)
		p.cfg.Observer.JobsReaped(r)
	}
}

func (p *Pool) prune(ctx context.Context) {
	n, err := p.store.Prune(ctx, p.cfg.Retention)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			p.log.Error("prune failed", "err", err)
		}
		return
	}
	if n > 0 {
		p.log.Debug("pruned succeeded jobs", "count", n)
	}
}

// waitOr reports whether done closed within d.
func waitOr(done <-chan struct{}, d time.Duration) bool {
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

type nopObserver struct{}

func (nopObserver) JobStarted(job.Job)                          {}
func (nopObserver) JobFinished(job.Job, Outcome, time.Duration) {}
func (nopObserver) JobsReaped(store.Reaped)                     {}
