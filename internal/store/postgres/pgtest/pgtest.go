// Package pgtest gives each test its own schema in a shared Postgres server.
package pgtest

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

// URL returns a database URL whose search_path is a fresh schema, so tests
// can run in parallel against one server. It skips the test unless
// RELAYQ_TEST_DATABASE_URL is set.
func URL(t testing.TB) string {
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
