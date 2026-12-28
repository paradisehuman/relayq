package postgres

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/paradisehuman/relayq/internal/store"
	"github.com/paradisehuman/relayq/internal/store/storetest"
)

// testURL returns a database URL whose search_path is a fresh schema, so tests
// can run in parallel against one server.
func testURL(t testing.TB) string {
	t.Helper()
	base := os.Getenv("RELAYQ_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("RELAYQ_TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("relayq_test_%d", rand.Uint64())
	exec := func(sql string) {
		conn, err := pgx.Connect(ctx, base)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE SCHEMA " + schema)
	t.Cleanup(func() { exec("DROP SCHEMA " + schema + " CASCADE") })
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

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
	storetest.Run(t, func(t *testing.T) store.Store { return open(t, testURL(t)) })
}

func TestNodesCanMigrateConcurrently(t *testing.T) {
	t.Parallel()
	dbURL := testURL(t)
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
	dbURL := testURL(t)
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
