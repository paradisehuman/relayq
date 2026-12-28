// Package memory is an in-process store. It is fast and needs no setup, but it
// serves a single node and loses everything when the process exits.
package memory

import (
	"cmp"
	"container/heap"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/store"
)

// smallState is the size up to which listing a state sorts its members
// instead of walking all jobs from the newest down.
const smallState = 1000

type entry struct {
	job.Job
	leaseUntil time.Time
	index      int // position in its type's heap while pending
}

// Store keeps all jobs in maps guarded by one mutex. Pending jobs also sit in a
// heap per type, ordered by due time.
type Store struct {
	mu      sync.Mutex
	lastID  int64
	jobs    map[int64]*entry
	byState map[job.State]map[int64]*entry
	pending map[string]*dueHeap
	keys    map[string]int64
	wake    chan struct{}
}

var _ store.Store = (*Store)(nil)

// New returns an empty store.
func New() *Store {
	return &Store{
		jobs: map[int64]*entry{},
		byState: map[job.State]map[int64]*entry{
			job.Pending: {}, job.Running: {}, job.Succeeded: {}, job.Dead: {},
		},
		pending: map[string]*dueHeap{},
		keys:    map[string]int64{},
		wake:    make(chan struct{}, 1),
	}
}

func (s *Store) Enqueue(_ context.Context, spec job.Spec) (job.Job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if spec.IdempotencyKey != "" {
		if id, ok := s.keys[spec.IdempotencyKey]; ok {
			return s.jobs[id].Job, false, nil
		}
	}
	now := time.Now()
	runAt := spec.RunAt
	if runAt.IsZero() {
		runAt = now.Add(spec.Delay)
	}
	s.lastID++
	e := &entry{Job: job.Job{
		ID:             s.lastID,
		Type:           spec.Type,
		Payload:        spec.Payload,
		MaxAttempts:    spec.MaxAttempts,
		Timeout:        spec.Timeout,
		IdempotencyKey: spec.IdempotencyKey,
		CreatedAt:      now,
	}}
	s.jobs[e.ID] = e
	if e.IdempotencyKey != "" {
		s.keys[e.IdempotencyKey] = e.ID
	}
	s.schedule(e, runAt)
	return e.Job, true, nil
}

func (s *Store) Claim(_ context.Context, p store.ClaimParams) ([]job.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var claimed []job.Job
	for len(claimed) < p.Limit {
		var next *dueHeap
		for _, typ := range p.Types {
			h := s.pending[typ]
			if h == nil || h.Len() == 0 || (*h)[0].RunAt.After(now) {
				continue
			}
			if next == nil || earlier((*h)[0], (*next)[0]) {
				next = h
			}
		}
		if next == nil {
			break
		}
		e := (*next)[0]
		s.setState(e, job.Running)
		e.Attempt++
		e.Fence++
		e.Worker = p.Worker
		e.StartedAt = now
		e.leaseUntil = now.Add(p.Lease)
		claimed = append(claimed, e.Job)
	}
	return claimed, nil
}

func (s *Store) Extend(_ context.Context, ref store.Ref, lease time.Duration) error {
	return s.withClaim(ref, func(e *entry) { e.leaseUntil = time.Now().Add(lease) })
}

func (s *Store) Complete(_ context.Context, ref store.Ref) error {
	return s.withClaim(ref, func(e *entry) { s.finish(e, job.Succeeded) })
}

func (s *Store) Retry(_ context.Context, ref store.Ref, delay time.Duration, reason string) error {
	return s.withClaim(ref, func(e *entry) {
		e.LastError = reason
		s.schedule(e, time.Now().Add(delay))
	})
}

func (s *Store) Bury(_ context.Context, ref store.Ref, reason string) error {
	return s.withClaim(ref, func(e *entry) {
		e.LastError = reason
		s.finish(e, job.Dead)
	})
}

func (s *Store) Release(_ context.Context, ref store.Ref) error {
	return s.withClaim(ref, func(e *entry) {
		e.Attempt--
		s.schedule(e, time.Now())
	})
}

func (s *Store) ReapExpired(context.Context) (store.Reaped, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var r store.Reaped
	now := time.Now()
	for _, e := range s.byState[job.Running] {
		if e.leaseUntil.After(now) {
			continue
		}
		e.LastError = store.LeaseExpiredReason
		if e.Attempt >= e.MaxAttempts {
			s.finish(e, job.Dead)
			r.Dead++
		} else {
			s.schedule(e, now)
			r.Retried++
		}
	}
	return r, nil
}

func (s *Store) Get(_ context.Context, id int64) (job.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.jobs[id]
	if !ok {
		return job.Job{}, store.ErrNotFound
	}
	return e.Job, nil
}

func (s *Store) List(_ context.Context, f store.Filter) ([]job.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []job.Job
	add := func(e *entry) {
		if (f.State == "" || e.State == f.State) && (f.Type == "" || e.Type == f.Type) &&
			(f.Before == 0 || e.ID < f.Before) {
			out = append(out, e.Job)
		}
	}
	if members := s.byState[f.State]; f.State != "" && len(members) <= smallState {
		for _, e := range members {
			add(e)
		}
		slices.SortFunc(out, func(a, b job.Job) int { return cmp.Compare(b.ID, a.ID) })
		return out[:min(len(out), f.Limit)], nil
	}
	for id, seen := s.lastID, 0; id > 0 && seen < len(s.jobs) && len(out) < f.Limit; id-- {
		if e, ok := s.jobs[id]; ok {
			seen++
			add(e)
		}
	}
	return out, nil
}

func (s *Store) Requeue(_ context.Context, id int64) (job.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.jobs[id]
	if !ok {
		return job.Job{}, store.ErrNotFound
	}
	if e.State != job.Dead {
		return job.Job{}, store.ErrConflict
	}
	e.Attempt = 0
	e.FinishedAt = time.Time{}
	s.schedule(e, time.Now())
	return e.Job, nil
}

func (s *Store) Delete(_ context.Context, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.jobs[id]
	if !ok {
		return store.ErrNotFound
	}
	if e.State == job.Running {
		return store.ErrConflict
	}
	s.remove(e)
	return nil
}

func (s *Store) Prune(_ context.Context, age time.Duration) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := time.Now().Add(-age)
	var n int64
	for _, e := range s.byState[job.Succeeded] {
		if e.FinishedAt.Before(cutoff) {
			s.remove(e)
			n++
		}
	}
	return n, nil
}

func (s *Store) Stats(context.Context) (store.Stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := store.Stats{
		Running:   int64(len(s.byState[job.Running])),
		Succeeded: int64(len(s.byState[job.Succeeded])),
		Dead:      int64(len(s.byState[job.Dead])),
	}
	now := time.Now()
	for _, h := range s.pending {
		due := h.countDue(0, now)
		st.Ready += due
		st.Scheduled += int64(h.Len()) - due
	}
	return st, nil
}

func (s *Store) Wake() <-chan struct{}      { return s.wake }
func (s *Store) Ping(context.Context) error { return nil }
func (s *Store) Close()                     {}

// withClaim runs fn if ref still holds its job.
func (s *Store) withClaim(ref store.Ref, fn func(*entry)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.jobs[ref.ID]
	if !ok || e.State != job.Running || e.Fence != ref.Fence {
		return store.ErrLeaseLost
	}
	fn(e)
	return nil
}

// schedule makes a job pending and due at runAt.
func (s *Store) schedule(e *entry, runAt time.Time) {
	e.RunAt = runAt
	s.setState(e, job.Pending)
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Store) finish(e *entry, state job.State) {
	e.FinishedAt = time.Now()
	s.setState(e, state)
}

// setState keeps the state index and the pending heaps in step with the job.
func (s *Store) setState(e *entry, state job.State) {
	s.unindex(e)
	e.State = state
	s.byState[state][e.ID] = e
	if state == job.Pending {
		h := s.pending[e.Type]
		if h == nil {
			h = &dueHeap{}
			s.pending[e.Type] = h
		}
		heap.Push(h, e)
	}
}

func (s *Store) unindex(e *entry) {
	if e.State == "" { // brand new
		return
	}
	delete(s.byState[e.State], e.ID)
	if e.State == job.Pending {
		heap.Remove(s.pending[e.Type], e.index)
	}
}

func (s *Store) remove(e *entry) {
	s.unindex(e)
	delete(s.jobs, e.ID)
	if e.IdempotencyKey != "" {
		delete(s.keys, e.IdempotencyKey)
	}
}

// dueHeap orders pending jobs by due time, then by ID.
type dueHeap []*entry

func earlier(a, b *entry) bool {
	if c := a.RunAt.Compare(b.RunAt); c != 0 {
		return c < 0
	}
	return a.ID < b.ID
}

func (h dueHeap) Len() int           { return len(h) }
func (h dueHeap) Less(i, j int) bool { return earlier(h[i], h[j]) }
func (h dueHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *dueHeap) Push(x any) {
	e := x.(*entry)
	e.index = len(*h)
	*h = append(*h, e)
}
func (h *dueHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return e
}

// countDue counts due jobs in the subtree at i. A job that is not due has no
// due descendants, so the walk only visits due jobs and their children.
func (h dueHeap) countDue(i int, now time.Time) int64 {
	if i >= len(h) || h[i].RunAt.After(now) {
		return 0
	}
	return 1 + h.countDue(2*i+1, now) + h.countDue(2*i+2, now)
}
