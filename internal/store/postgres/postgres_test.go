package postgres

import (
	"context"
	"sync"
	"testing"

	"github.com/paradisehuman/relayq/internal/store"
	"github.com/paradisehuman/relayq/internal/store/postgres/pgtest"
	"github.com/paradisehuman/relayq/internal/store/storetest"
)

func open(t testing.TB, dbURL string) *Store {
	t.Helper()
	s, err := Open(context.Background(), dbURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func TestContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store { return open(t, pgtest.URL(t)) })
}

func TestNodesCanMigrateConcurrently(t *testing.T) {
	t.Parallel()
	dbURL := pgtest.URL(t)
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := Open(context.Background(), dbURL)
			if err != nil {
				t.Error(err)
				return
			}
			s.Close()
		}()
	}
	wg.Wait()
}

func TestJobsSurviveReopening(t *testing.T) {
	t.Parallel()
	dbURL := pgtest.URL(t)
	first := open(t, dbURL)
	j, _, err := first.Enqueue(context.Background(), storetest.Spec("a"))
	if err != nil {
		t.Fatal(err)
	}
	first.Close()
	if _, err := open(t, dbURL).Get(context.Background(), j.ID); err != nil {
		t.Fatal(err)
	}
}
