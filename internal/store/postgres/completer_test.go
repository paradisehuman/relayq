package postgres

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/paradisehuman/relayq/internal/store"
	"github.com/paradisehuman/relayq/internal/store/postgres/pgtest"
	"github.com/paradisehuman/relayq/internal/store/storetest"
)

// Completions that share a write must still each get their own verdict, even
// when a stale and a current claim of the same job land in one batch.
func TestConcurrentCompletionsGetTheirOwnResults(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := open(t, pgtest.URL(t))
	const jobs = 200
	for range jobs {
		if _, _, err := s.Enqueue(ctx, storetest.Spec("a")); err != nil {
			t.Fatal(err)
		}
	}
	claimed, err := s.Claim(ctx, store.ClaimParams{Types: []string{"a"}, Limit: jobs, Lease: time.Minute})
	if err != nil || len(claimed) != jobs {
		t.Fatalf("claimed %d jobs, err %v", len(claimed), err)
	}
	var wg sync.WaitGroup
	for _, j := range claimed {
		current := store.RefOf(j)
		stale := store.Ref{ID: j.ID, Fence: j.Fence - 1}
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := s.Complete(ctx, stale); !errors.Is(err, store.ErrLeaseLost) {
				t.Errorf("stale claim of job %d: err = %v, want lease lost", stale.ID, err)
			}
		}()
		go func() {
			defer wg.Done()
			if err := s.Complete(ctx, current); err != nil {
				t.Errorf("current claim of job %d: %v", current.ID, err)
			}
		}()
	}
	wg.Wait()
	if st, _ := s.Stats(ctx); st.Succeeded != jobs {
		t.Fatalf("%d jobs succeeded, want %d", st.Succeeded, jobs)
	}
}

func TestCompletionsShareWrites(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var sizes []int
	first := make(chan struct{})
	release := make(chan struct{})
	c := newCompleter(func(_ context.Context, refs []store.Ref) (map[store.Ref]bool, error) {
		mu.Lock()
		sizes = append(sizes, len(refs))
		n := len(sizes)
		mu.Unlock()
		if n == 1 {
			close(first)
			<-release
		}
		done := map[store.Ref]bool{}
		for _, r := range refs {
			done[r] = true
		}
		return done, nil
	})
	defer c.close()
	var wg sync.WaitGroup
	complete := func(id int64) {
		defer wg.Done()
		if err := c.complete(context.Background(), store.Ref{ID: id}); err != nil {
			t.Error(err)
		}
	}
	wg.Add(1)
	go complete(0)
	<-first
	for i := range 20 {
		wg.Add(1)
		go complete(int64(i + 1))
	}
	time.Sleep(50 * time.Millisecond) // let them queue behind the first write
	close(release)
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if len(sizes) != 2 || sizes[1] != 20 {
		t.Fatalf("batch sizes %v, want [1 20]", sizes)
	}
}

func TestCompleteFailsRatherThanHangs(t *testing.T) {
	t.Parallel()
	broken := errors.New("connection refused")
	c := newCompleter(func(context.Context, []store.Ref) (map[store.Ref]bool, error) { return nil, broken })
	if err := c.complete(context.Background(), store.Ref{ID: 1}); !errors.Is(err, broken) {
		t.Errorf("failed write: err = %v", err)
	}
	c.close()
	if err := c.complete(context.Background(), store.Ref{ID: 1}); err == nil {
		t.Error("complete after close: no error")
	}
}
