package bench

import (
	"context"
	"fmt"
	"testing"
)

// The experiments run candidate SQL directly, so rejected designs stay
// measurable without living in the product.

const claimBatch = `
WITH due AS (
	SELECT id FROM jobs WHERE state = 'pending' AND run_at <= now()
	ORDER BY run_at, id LIMIT $1 FOR UPDATE %s
)
UPDATE jobs j SET state = 'running', attempt = attempt + 1, fence = fence + 1,
	lease_until = now() + interval '30 seconds', started_at = now()
FROM due WHERE j.id = due.id RETURNING j.id`

// Does SKIP LOCKED matter with 10 nodes claiming at once?
func BenchmarkExperimentClaimLocking(b *testing.B) {
	for _, lock := range []string{"SKIP LOCKED", ""} {
		name := "skip-locked"
		if lock == "" {
			name = "plain-for-update"
		}
		b.Run(name, func(b *testing.B) {
			pool := rawPool(b, 10)
			fill(b, execer{pool}, b.N)
			sql := fmt.Sprintf(claimBatch, lock)
			b.ResetTimer()
			parallel(b, 10, func(int) error {
				_, err := pool.Exec(context.Background(), sql, 1)
				return err
			})
			b.StopTimer()
			var claimed int
			if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM jobs WHERE state = 'running'").Scan(&claimed); err != nil {
				b.Fatal(err)
			}
			perSecond(b, claimed, "jobs/s")
			b.ReportMetric(100*float64(b.N-claimed)/float64(b.N), "%empty-claims")
		})
	}
}

// How much does claiming several jobs per round trip save?
func BenchmarkExperimentClaimBatch(b *testing.B) {
	for _, size := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			pool := rawPool(b, 10)
			fill(b, execer{pool}, b.N)
			sql := fmt.Sprintf(claimBatch, "SKIP LOCKED")
			b.ResetTimer()
			parallel(b, 10, func(i int) error {
				if i%size != 0 {
					return nil
				}
				_, err := pool.Exec(context.Background(), sql, size)
				return err
			})
			b.StopTimer()
			perSecond(b, b.N, "jobs/s")
		})
	}
}

// What does announcing every job with NOTIFY cost the producers?
func BenchmarkExperimentNotify(b *testing.B) {
	const insert = `INSERT INTO jobs (type, payload, max_attempts, timeout_ms, run_at) VALUES ('echo', 'null', 5, 30000, now())`
	for name, sql := range map[string]string{
		"plain":  insert + " RETURNING id",
		"notify": "WITH j AS (" + insert + " RETURNING id) SELECT pg_notify('relayq', '') FROM j",
	} {
		b.Run(name, func(b *testing.B) {
			pool := rawPool(b, 50)
			b.ResetTimer()
			parallel(b, 50, func(int) error {
				_, err := pool.Exec(context.Background(), sql)
				return err
			})
			b.StopTimer()
			perSecond(b, b.N, "jobs/s")
		})
	}
}

// Is recording results in groups worth the extra code?
func BenchmarkExperimentCompleteBatch(b *testing.B) {
	for _, size := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			pool := rawPool(b, 10)
			fill(b, execer{pool}, b.N)
			if _, err := pool.Exec(context.Background(), "UPDATE jobs SET state = 'running', fence = 1"); err != nil {
				b.Fatal(err)
			}
			if _, err := pool.Exec(context.Background(), "VACUUM ANALYZE jobs"); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			parallel(b, 10, func(i int) error {
				if i%size != 0 {
					return nil
				}
				ids, fences := make([]int64, size), make([]int64, size)
				for k := range ids {
					ids[k], fences[k] = int64(i+k+1), 1
				}
				_, err := pool.Exec(context.Background(), `UPDATE jobs j SET state = 'succeeded', finished_at = now()
					FROM unnest($1::bigint[], $2::bigint[]) AS done(id, fence)
					WHERE j.id = done.id AND j.fence = done.fence AND j.state = 'running'`, ids, fences)
				return err
			})
			b.StopTimer()
			perSecond(b, b.N, "jobs/s")
		})
	}
}

// Do partial indexes keep claims fast behind a million finished jobs?
func BenchmarkExperimentHistory(b *testing.B) {
	for _, index := range []string{"partial", "full"} {
		b.Run(index+"-index", func(b *testing.B) {
			pool := rawPool(b, 10)
			ctx := context.Background()
			if index == "full" {
				if _, err := pool.Exec(ctx, "DROP INDEX jobs_pending; CREATE INDEX jobs_pending ON jobs (run_at, id)"); err != nil {
					b.Fatal(err)
				}
			}
			if _, err := pool.Exec(ctx, `INSERT INTO jobs (type, payload, max_attempts, timeout_ms, run_at, state, finished_at)
				SELECT 'echo', 'null', 5, 30000, now() - interval '1 hour', 'succeeded', now() FROM generate_series(1, 1000000)`); err != nil {
				b.Fatal(err)
			}
			fill(b, execer{pool}, b.N)
			b.ResetTimer()
			parallel(b, 10, func(int) error {
				_, err := pool.Exec(ctx, fmt.Sprintf(claimBatch, "SKIP LOCKED"), 1)
				return err
			})
			b.StopTimer()
			perSecond(b, b.N, "claims/s")
		})
	}
}
