// Package storetest is the behavioural contract every store must satisfy.
// Running one suite against all backends is what makes them interchangeable.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/store"
)

const (
	longLease  = time.Minute
	shortLease = 30 * time.Millisecond
)

// Run exercises the full contract. open must return an empty store.
func Run(t *testing.T, open func(t *testing.T) store.Store) {
	tests := []struct {
		name string
		fn   func(*testing.T, store.Store)
	}{
		{"EnqueueRecordsTheSpec", enqueueRecordsTheSpec},
		{"IdempotencyKeyReturnsTheExistingJob", idempotencyKey},
		{"ConcurrentEnqueueWithOneKeyCreatesOneJob", idempotencyKeyRace},
		{"ClaimTakesOldestDueFirst", claimOrder},
		{"ClaimSkipsOtherTypes", claimTypes},
		{"ClaimWaitsForScheduledJobs", claimScheduled},
		{"ConcurrentClaimsNeverShareAJob", claimRace},
		{"CompleteFinishesTheJob", complete},
		{"RetryReturnsTheJobAfterTheDelay", retry},
		{"BuryMovesTheJobToTheDeadLetterQueue", bury},
		{"ReleaseRefundsTheAttempt", release},
		{"ExtendKeepsTheJobFromBeingReaped", extend},
		{"ReapReturnsExpiredJobs", reapRetries},
		{"ReapBuriesJobsOutOfAttempts", reapBuries},
		{"StaleWorkerCannotTouchAReclaimedJob", fencing},
		{"RequeueResetsADeadJob", requeue},
		{"DeleteRefusesRunningJobs", deleteJob},
		{"DeleteFreesTheIdempotencyKey", deleteFreesKey},
		{"ListFiltersAndPaginates", list},
		{"StatsCountEveryState", stats},
		{"PruneRemovesOnlyOldSucceededJobs", prune},
		{"EnqueueWakesConsumers", wake},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tt.fn(t, open(t))
		})
	}
}

// Spec returns a plain job spec of the given type.
func Spec(typ string) job.Spec {
	return job.Spec{Type: typ, Payload: []byte(`{"n":1}`), MaxAttempts: 3, Timeout: 30 * time.Second}
}

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

func enqueue(t *testing.T, s store.Store, sp job.Spec) job.Job {
	t.Helper()
	j, created, err := s.Enqueue(context.Background(), sp)
	check(t, err)
	if !created {
		t.Fatal("job was not created")
	}
	return j
}

func claim(t *testing.T, s store.Store, limit int, lease time.Duration, types ...string) []job.Job {
	t.Helper()
	if len(types) == 0 {
		types = []string{"a"}
	}
	jobs, err := s.Claim(context.Background(), store.ClaimParams{Worker: "w1", Types: types, Limit: limit, Lease: lease})
	check(t, err)
	return jobs
}

func claimOne(t *testing.T, s store.Store, lease time.Duration) job.Job {
	t.Helper()
	jobs := claim(t, s, 1, lease)
	if len(jobs) != 1 {
		t.Fatalf("claimed %d jobs, want 1", len(jobs))
	}
	return jobs[0]
}

func get(t *testing.T, s store.Store, id int64) job.Job {
	t.Helper()
	return must[job.Job](t)(s.Get(context.Background(), id))
}

func enqueueRecordsTheSpec(t *testing.T, s store.Store) {
	sp := Spec("a")
	sp.IdempotencyKey = "k"
	id := enqueue(t, s, sp).ID
	j := get(t, s, id)
	if j.Type != "a" || string(j.Payload) != `{"n":1}` || j.State != job.Pending || j.Attempt != 0 ||
		j.MaxAttempts != 3 || j.Timeout != 30*time.Second || j.IdempotencyKey != "k" {
		t.Fatalf("unexpected job: %+v", j)
	}
	if j.CreatedAt.IsZero() || j.RunAt.IsZero() || !j.StartedAt.IsZero() || !j.FinishedAt.IsZero() {
		t.Fatalf("unexpected timestamps: %+v", j)
	}
	_, err := s.Get(context.Background(), id+1000)
	wantErr(t, err, store.ErrNotFound)
}

func idempotencyKey(t *testing.T, s store.Store) {
	sp := Spec("a")
	sp.IdempotencyKey = "order-1"
	first := enqueue(t, s, sp)
	second, created, err := s.Enqueue(context.Background(), sp)
	check(t, err)
	if created || second.ID != first.ID {
		t.Fatalf("created=%v id=%d, want existing job %d", created, second.ID, first.ID)
	}
}

func idempotencyKeyRace(t *testing.T, s store.Store) {
	sp := Spec("a")
	sp.IdempotencyKey = "same"
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		created int
	)
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ok, err := s.Enqueue(context.Background(), sp)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if ok {
				created++
			}
		}()
	}
	wg.Wait()
	if created != 1 {
		t.Fatalf("created %d jobs, want 1", created)
	}
}

func claimOrder(t *testing.T, s store.Store) {
	now := time.Now()
	var want []int64
	for _, age := range []time.Duration{time.Minute, 3 * time.Minute, 2 * time.Minute} {
		sp := Spec("a")
		sp.RunAt = now.Add(-age)
		want = append(want, enqueue(t, s, sp).ID)
	}
	want = []int64{want[1], want[2], want[0]}
	for i, id := range want {
		j := claimOne(t, s, longLease)
		if j.ID != id {
			t.Fatalf("claim %d returned job %d, want %d", i, j.ID, id)
		}
		if j.State != job.Running || j.Attempt != 1 || j.Worker != "w1" || j.StartedAt.IsZero() {
			t.Fatalf("unexpected claimed job: %+v", j)
		}
	}
	if extra := claim(t, s, 1, longLease); len(extra) != 0 {
		t.Fatalf("claimed %d jobs from an empty queue", len(extra))
	}
}

func claimTypes(t *testing.T, s store.Store) {
	enqueue(t, s, Spec("a"))
	b := enqueue(t, s, Spec("b"))
	c := enqueue(t, s, Spec("c"))
	got := claim(t, s, 10, longLease, "b", "c")
	if len(got) != 2 || got[0].ID+got[1].ID != b.ID+c.ID {
		t.Fatalf("claimed %+v, want only jobs %d and %d", got, b.ID, c.ID)
	}
}

func claimScheduled(t *testing.T, s store.Store) {
	sp := Spec("a")
	sp.Delay = 150 * time.Millisecond
	enqueue(t, s, sp)
	if got := claim(t, s, 1, longLease); len(got) != 0 {
		t.Fatal("claimed a job before it was due")
	}
	time.Sleep(200 * time.Millisecond)
	claimOne(t, s, longLease)
}

func claimRace(t *testing.T, s store.Store) {
	const (
		rounds   = 30
		claimers = 8
		limit    = 3
	)
	// Every round, all claimers go after the same few jobs at the same moment.
	for range rounds {
		want := map[int64]bool{}
		for range claimers * limit / 2 {
			want[enqueue(t, s, Spec("a")).ID] = true
		}
		start := make(chan struct{})
		claims := make(chan []job.Job, claimers)
		for w := range claimers {
			go func() {
				<-start
				jobs, err := s.Claim(context.Background(), store.ClaimParams{
					Worker: fmt.Sprint(w), Types: []string{"a"}, Limit: limit, Lease: longLease,
				})
				if err != nil {
					t.Error(err)
				}
				claims <- jobs
			}()
		}
		close(start)
		for range claimers {
			for _, j := range <-claims {
				if !want[j.ID] {
					t.Fatalf("job %d was claimed twice", j.ID)
				}
				delete(want, j.ID)
			}
		}
		// SKIP LOCKED may leave jobs behind for the next claim, never lose them.
		for _, j := range claim(t, s, len(want)+1, longLease) {
			delete(want, j.ID)
		}
		if len(want) != 0 {
			t.Fatalf("%d jobs were never claimed", len(want))
		}
	}
}

func complete(t *testing.T, s store.Store) {
	enqueue(t, s, Spec("a"))
	j := claimOne(t, s, longLease)
	check(t, s.Complete(context.Background(), store.RefOf(j)))
	if got := get(t, s, j.ID); got.State != job.Succeeded || got.FinishedAt.IsZero() {
		t.Fatalf("unexpected job: %+v", got)
	}
	wantErr(t, s.Complete(context.Background(), store.RefOf(j)), store.ErrLeaseLost)
}

func retry(t *testing.T, s store.Store) {
	enqueue(t, s, Spec("a"))
	j := claimOne(t, s, longLease)
	check(t, s.Retry(context.Background(), store.RefOf(j), 150*time.Millisecond, "boom"))
	if got := get(t, s, j.ID); got.State != job.Pending || got.LastError != "boom" || got.Attempt != 1 {
		t.Fatalf("unexpected job: %+v", got)
	}
	if got := claim(t, s, 1, longLease); len(got) != 0 {
		t.Fatal("claimed a job during its backoff")
	}
	time.Sleep(200 * time.Millisecond)
	if again := claimOne(t, s, longLease); again.Attempt != 2 || again.Fence <= j.Fence {
		t.Fatalf("unexpected second claim: %+v", again)
	}
}

func bury(t *testing.T, s store.Store) {
	enqueue(t, s, Spec("a"))
	j := claimOne(t, s, longLease)
	check(t, s.Bury(context.Background(), store.RefOf(j), "fatal"))
	if got := get(t, s, j.ID); got.State != job.Dead || got.LastError != "fatal" || got.FinishedAt.IsZero() {
		t.Fatalf("unexpected job: %+v", got)
	}
	if got := claim(t, s, 1, longLease); len(got) != 0 {
		t.Fatal("claimed a dead job")
	}
}

func release(t *testing.T, s store.Store) {
	enqueue(t, s, Spec("a"))
	j := claimOne(t, s, longLease)
	check(t, s.Release(context.Background(), store.RefOf(j)))
	again := claimOne(t, s, longLease)
	if again.ID != j.ID || again.Attempt != 1 || again.Fence <= j.Fence {
		t.Fatalf("unexpected job after release: %+v", again)
	}
}

func extend(t *testing.T, s store.Store) {
	enqueue(t, s, Spec("a"))
	j := claimOne(t, s, shortLease)
	check(t, s.Extend(context.Background(), store.RefOf(j), longLease))
	time.Sleep(2 * shortLease)
	if r := must[store.Reaped](t)(s.ReapExpired(context.Background())); r != (store.Reaped{}) {
		t.Fatalf("reaped %+v, want nothing", r)
	}
	check(t, s.Complete(context.Background(), store.RefOf(j)))
}

func reapRetries(t *testing.T, s store.Store) {
	enqueue(t, s, Spec("a"))
	j := claimOne(t, s, shortLease)
	time.Sleep(2 * shortLease)
	if r := must[store.Reaped](t)(s.ReapExpired(context.Background())); r != (store.Reaped{Retried: 1}) {
		t.Fatalf("reaped %+v, want one retried", r)
	}
	if got := get(t, s, j.ID); got.State != job.Pending || got.Attempt != 1 || got.LastError == "" {
		t.Fatalf("unexpected job: %+v", got)
	}
}

func reapBuries(t *testing.T, s store.Store) {
	sp := Spec("a")
	sp.MaxAttempts = 1
	enqueue(t, s, sp)
	j := claimOne(t, s, shortLease)
	time.Sleep(2 * shortLease)
	if r := must[store.Reaped](t)(s.ReapExpired(context.Background())); r != (store.Reaped{Dead: 1}) {
		t.Fatalf("reaped %+v, want one dead", r)
	}
	if got := get(t, s, j.ID); got.State != job.Dead || got.FinishedAt.IsZero() {
		t.Fatalf("unexpected job: %+v", got)
	}
}

func fencing(t *testing.T, s store.Store) {
	ctx := context.Background()
	enqueue(t, s, Spec("a"))
	stale := store.RefOf(claimOne(t, s, shortLease))
	time.Sleep(2 * shortLease)
	must[store.Reaped](t)(s.ReapExpired(ctx))
	current := claimOne(t, s, longLease)

	wantErr(t, s.Complete(ctx, stale), store.ErrLeaseLost)
	wantErr(t, s.Retry(ctx, stale, 0, "x"), store.ErrLeaseLost)
	wantErr(t, s.Bury(ctx, stale, "x"), store.ErrLeaseLost)
	wantErr(t, s.Release(ctx, stale), store.ErrLeaseLost)
	wantErr(t, s.Extend(ctx, stale, longLease), store.ErrLeaseLost)

	if got := get(t, s, current.ID); got.State != job.Running || got.Fence != current.Fence {
		t.Fatalf("stale worker changed the job: %+v", got)
	}
	check(t, s.Complete(ctx, store.RefOf(current)))
}

func requeue(t *testing.T, s store.Store) {
	ctx := context.Background()
	id := enqueue(t, s, Spec("a")).ID
	_, err := s.Requeue(ctx, id)
	wantErr(t, err, store.ErrConflict)
	check(t, s.Bury(ctx, store.RefOf(claimOne(t, s, longLease)), "fatal"))

	j := must[job.Job](t)(s.Requeue(ctx, id))
	if j.State != job.Pending || j.Attempt != 0 || !j.FinishedAt.IsZero() {
		t.Fatalf("unexpected job: %+v", j)
	}
	claimOne(t, s, longLease)
	_, err = s.Requeue(ctx, id+1000)
	wantErr(t, err, store.ErrNotFound)
}

func deleteJob(t *testing.T, s store.Store) {
	ctx := context.Background()
	id := enqueue(t, s, Spec("a")).ID
	j := claimOne(t, s, longLease)
	wantErr(t, s.Delete(ctx, id), store.ErrConflict)
	check(t, s.Bury(ctx, store.RefOf(j), "x"))
	check(t, s.Delete(ctx, id))
	wantErr(t, s.Delete(ctx, id), store.ErrNotFound)

	pending := enqueue(t, s, Spec("a")).ID
	check(t, s.Delete(ctx, pending))
	if got := claim(t, s, 1, longLease); len(got) != 0 {
		t.Fatal("claimed a deleted job")
	}
}

func deleteFreesKey(t *testing.T, s store.Store) {
	sp := Spec("a")
	sp.IdempotencyKey = "k"
	check(t, s.Delete(context.Background(), enqueue(t, s, sp).ID))
	enqueue(t, s, sp)
}

func list(t *testing.T, s store.Store) {
	ctx := context.Background()
	var ids []int64
	for _, typ := range []string{"a", "b", "a", "a"} {
		ids = append(ids, enqueue(t, s, Spec(typ)).ID)
	}
	check(t, s.Bury(ctx, store.RefOf(claimOne(t, s, longLease)), "x")) // ids[0]

	tests := []struct {
		name string
		f    store.Filter
		want []int64
	}{
		{"all", store.Filter{Limit: 10}, []int64{ids[3], ids[2], ids[1], ids[0]}},
		{"limit", store.Filter{Limit: 2}, []int64{ids[3], ids[2]}},
		{"before", store.Filter{Limit: 10, Before: ids[2]}, []int64{ids[1], ids[0]}},
		{"type", store.Filter{Limit: 10, Type: "b"}, []int64{ids[1]}},
		{"dead", store.Filter{Limit: 10, State: job.Dead}, []int64{ids[0]}},
		{"state and type", store.Filter{Limit: 10, State: job.Pending, Type: "a"}, []int64{ids[3], ids[2]}},
		{"none", store.Filter{Limit: 10, State: job.Succeeded}, nil},
	}
	for _, tt := range tests {
		jobs := must[[]job.Job](t)(s.List(ctx, tt.f))
		var got []int64
		for _, j := range jobs {
			got = append(got, j.ID)
		}
		if fmt.Sprint(got) != fmt.Sprint(tt.want) {
			t.Errorf("%s: got %v, want %v", tt.name, got, tt.want)
		}
	}
}

func stats(t *testing.T, s store.Store) {
	ctx := context.Background()
	for range 5 {
		enqueue(t, s, Spec("a"))
	}
	later := Spec("a")
	later.Delay = time.Hour
	enqueue(t, s, later)

	jobs := claim(t, s, 3, longLease)
	check(t, s.Complete(ctx, store.RefOf(jobs[0])))
	check(t, s.Bury(ctx, store.RefOf(jobs[1]), "x"))

	want := store.Stats{Ready: 2, Scheduled: 1, Running: 1, Succeeded: 1, Dead: 1}
	if got := must[store.Stats](t)(s.Stats(ctx)); got != want {
		t.Fatalf("stats = %+v, want %+v", got, want)
	}
}

func prune(t *testing.T, s store.Store) {
	ctx := context.Background()
	for range 3 {
		enqueue(t, s, Spec("a"))
	}
	jobs := claim(t, s, 2, longLease)
	check(t, s.Complete(ctx, store.RefOf(jobs[0])))
	check(t, s.Bury(ctx, store.RefOf(jobs[1]), "x"))

	if n := must[int64](t)(s.Prune(ctx, time.Hour)); n != 0 {
		t.Fatalf("pruned %d recent jobs", n)
	}
	time.Sleep(20 * time.Millisecond)
	if n := must[int64](t)(s.Prune(ctx, 10*time.Millisecond)); n != 1 {
		t.Fatalf("pruned %d jobs, want 1", n)
	}
	_, err := s.Get(ctx, jobs[0].ID)
	wantErr(t, err, store.ErrNotFound)
	get(t, s, jobs[1].ID) // dead jobs stay until someone deals with them
}

func wake(t *testing.T, s store.Store) {
	enqueue(t, s, Spec("a"))
	select {
	case <-s.Wake():
	case <-time.After(2 * time.Second):
		t.Fatal("no wake-up after enqueue")
	}
}
