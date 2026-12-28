// Package postgres is a durable store that any number of nodes can share.
//
// All time comparisons use the database's clock, so nodes with skewed clocks
// still agree on which jobs are due and which leases have expired.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/store"
)

const pruneBatch = 5000

// Store is a queue backed by one Postgres table.
type Store struct {
	pool      *pgxpool.Pool
	completer *completer
	wake      chan struct{}
}

var _ store.Store = (*Store)(nil)

// Open connects to the database and brings its schema up to date.
func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate database: %w", err)
	}
	s := &Store{pool: pool, wake: make(chan struct{}, 1)}
	s.completer = newCompleter(s.completeAll)
	return s, nil
}

const columns = `j.id, j.type, j.payload, j.state, j.attempt, j.max_attempts, j.timeout_ms, j.fence, j.run_at,
	j.worker, j.last_error, coalesce(j.idempotency_key, ''), j.created_at, j.started_at, j.finished_at`

func scan(row pgx.CollectableRow) (job.Job, error) {
	var (
		j                 job.Job
		timeoutMS         int64
		started, finished *time.Time
	)
	err := row.Scan(&j.ID, &j.Type, &j.Payload, &j.State, &j.Attempt, &j.MaxAttempts, &timeoutMS, &j.Fence, &j.RunAt,
		&j.Worker, &j.LastError, &j.IdempotencyKey, &j.CreatedAt, &started, &finished)
	j.Timeout = time.Duration(timeoutMS) * time.Millisecond
	if started != nil {
		j.StartedAt = *started
	}
	if finished != nil {
		j.FinishedAt = *finished
	}
	return j, err
}

// one runs a query that returns at most one job. It returns ErrNotFound if
// there is none.
func (s *Store) one(ctx context.Context, sql string, args ...any) (job.Job, error) {
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return job.Job{}, err
	}
	j, err := pgx.CollectExactlyOneRow(rows, scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return job.Job{}, store.ErrNotFound
	}
	return j, err
}

const enqueueSQL = `
INSERT INTO jobs AS j (type, payload, max_attempts, timeout_ms, idempotency_key, run_at)
VALUES ($1, $2, $3, $4, nullif($5, ''), coalesce($6::timestamptz, now() + $7::bigint * interval '1 microsecond'))
ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
RETURNING ` + columns

func (s *Store) Enqueue(ctx context.Context, spec job.Spec) (job.Job, bool, error) {
	payload := spec.Payload
	if len(payload) == 0 {
		payload = []byte("null")
	}
	var runAt *time.Time
	if !spec.RunAt.IsZero() {
		runAt = &spec.RunAt
	}
	for {
		j, err := s.one(ctx, enqueueSQL, spec.Type, payload, spec.MaxAttempts, spec.Timeout.Milliseconds(),
			spec.IdempotencyKey, runAt, spec.Delay.Microseconds())
		if err == nil {
			s.nudge()
			return j, true, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return job.Job{}, false, err
		}
		// The key is taken. If its job is deleted before we read it, try again.
		j, err = s.one(ctx, `SELECT `+columns+` FROM jobs j WHERE idempotency_key = $1`, spec.IdempotencyKey)
		if !errors.Is(err, store.ErrNotFound) {
			return j, false, err
		}
	}
}

// SKIP LOCKED makes concurrent claimers pass over each other's rows instead of
// queueing up behind them.
const claimSQL = `
WITH due AS (
	SELECT id FROM jobs
	WHERE state = 'pending' AND run_at <= now() AND type = ANY($1)
	ORDER BY run_at, id
	LIMIT $2
	FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET state = 'running', attempt = j.attempt + 1, fence = j.fence + 1, worker = $3,
	lease_until = now() + $4::bigint * interval '1 microsecond', started_at = now()
FROM due
WHERE j.id = due.id
RETURNING ` + columns

func (s *Store) Claim(ctx context.Context, p store.ClaimParams) ([]job.Job, error) {
	rows, err := s.pool.Query(ctx, claimSQL, p.Types, p.Limit, p.Worker, p.Lease.Microseconds())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scan)
}

// update changes a job if ref still holds it. set may use parameters from $3.
func (s *Store) update(ctx context.Context, ref store.Ref, set string, args ...any) error {
	tag, err := s.pool.Exec(ctx, `UPDATE jobs SET `+set+` WHERE id = $1 AND fence = $2 AND state = 'running'`,
		append([]any{ref.ID, ref.Fence}, args...)...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return store.ErrLeaseLost
	}
	return nil
}

func (s *Store) Extend(ctx context.Context, ref store.Ref, lease time.Duration) error {
	return s.update(ctx, ref, `lease_until = now() + $3::bigint * interval '1 microsecond'`, lease.Microseconds())
}

func (s *Store) Complete(ctx context.Context, ref store.Ref) error {
	return s.completer.complete(ctx, ref)
}

const completeSQL = `
UPDATE jobs j
SET state = 'succeeded', finished_at = now(), lease_until = NULL
FROM unnest($1::bigint[], $2::bigint[]) AS claim(id, fence)
WHERE j.id = claim.id AND j.fence = claim.fence AND j.state = 'running'
RETURNING j.id, j.fence`

// completeAll marks jobs succeeded and returns the refs that still held theirs.
func (s *Store) completeAll(ctx context.Context, refs []store.Ref) (map[store.Ref]bool, error) {
	ids, fences := make([]int64, len(refs)), make([]int64, len(refs))
	for i, r := range refs {
		ids[i], fences[i] = r.ID, r.Fence
	}
	rows, err := s.pool.Query(ctx, completeSQL, ids, fences)
	if err != nil {
		return nil, err
	}
	done := make(map[store.Ref]bool, len(refs))
	var ref store.Ref
	_, err = pgx.ForEachRow(rows, []any{&ref.ID, &ref.Fence}, func() error {
		done[ref] = true
		return nil
	})
	return done, err
}

func (s *Store) Retry(ctx context.Context, ref store.Ref, delay time.Duration, reason string) error {
	return s.update(ctx, ref, `state = 'pending', lease_until = NULL, last_error = $4,
		run_at = now() + $3::bigint * interval '1 microsecond'`, delay.Microseconds(), reason)
}

func (s *Store) Bury(ctx context.Context, ref store.Ref, reason string) error {
	return s.update(ctx, ref, `state = 'dead', finished_at = now(), lease_until = NULL, last_error = $3`, reason)
}

func (s *Store) Release(ctx context.Context, ref store.Ref) error {
	return s.update(ctx, ref, `state = 'pending', attempt = attempt - 1, lease_until = NULL, run_at = now()`)
}

const reapSQL = `
WITH expired AS (
	SELECT id FROM jobs
	WHERE state = 'running' AND lease_until <= now()
	FOR UPDATE SKIP LOCKED
), reaped AS (
	UPDATE jobs j
	SET state       = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'pending' END,
	    finished_at = CASE WHEN attempt >= max_attempts THEN now() END,
	    run_at = now(), lease_until = NULL, last_error = $1
	FROM expired
	WHERE j.id = expired.id
	RETURNING j.state
)
SELECT count(*) FILTER (WHERE state = 'pending'), count(*) FILTER (WHERE state = 'dead') FROM reaped`

func (s *Store) ReapExpired(ctx context.Context) (store.Reaped, error) {
	var r store.Reaped
	err := s.pool.QueryRow(ctx, reapSQL, store.LeaseExpiredReason).Scan(&r.Retried, &r.Dead)
	if r.Retried > 0 {
		s.nudge()
	}
	return r, err
}

func (s *Store) Get(ctx context.Context, id int64) (job.Job, error) {
	return s.one(ctx, `SELECT `+columns+` FROM jobs j WHERE id = $1`, id)
}

func (s *Store) List(ctx context.Context, f store.Filter) ([]job.Job, error) {
	sql := `SELECT ` + columns + ` FROM jobs j WHERE true`
	var args []any
	where := func(cond string, arg any) {
		args = append(args, arg)
		sql += fmt.Sprintf(" AND "+cond, len(args))
	}
	if f.State != "" {
		where("state = $%d", f.State)
	}
	if f.Type != "" {
		where("type = $%d", f.Type)
	}
	if f.Before != 0 {
		where("id < $%d", f.Before)
	}
	args = append(args, f.Limit)
	sql += fmt.Sprintf(" ORDER BY id DESC LIMIT $%d", len(args))
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scan)
}

func (s *Store) Requeue(ctx context.Context, id int64) (job.Job, error) {
	j, err := s.one(ctx, `UPDATE jobs j SET state = 'pending', attempt = 0, finished_at = NULL, run_at = now()
		WHERE id = $1 AND state = 'dead' RETURNING `+columns, id)
	if errors.Is(err, store.ErrNotFound) {
		return job.Job{}, s.whyNot(ctx, id)
	}
	if err == nil {
		s.nudge()
	}
	return j, err
}

func (s *Store) Delete(ctx context.Context, id int64) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND state <> 'running'`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return s.whyNot(ctx, id)
	}
	return nil
}

// whyNot explains why a conditional change matched no row.
func (s *Store) whyNot(ctx context.Context, id int64) error {
	if _, err := s.Get(ctx, id); err != nil {
		return err
	}
	return store.ErrConflict
}

func (s *Store) Prune(ctx context.Context, age time.Duration) (int64, error) {
	var total int64
	for {
		// Small batches keep locks and transactions short.
		tag, err := s.pool.Exec(ctx, `DELETE FROM jobs WHERE id IN (
			SELECT id FROM jobs
			WHERE state = 'succeeded' AND finished_at < now() - $1::bigint * interval '1 microsecond'
			ORDER BY finished_at LIMIT $2 FOR UPDATE SKIP LOCKED)`, age.Microseconds(), pruneBatch)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < pruneBatch {
			return total, nil
		}
	}
}

// Each subquery is answered from the partial index for its state.
const statsSQL = `SELECT
	(SELECT count(*) FROM jobs WHERE state = 'pending' AND run_at <= now()),
	(SELECT count(*) FROM jobs WHERE state = 'pending' AND run_at > now()),
	(SELECT count(*) FROM jobs WHERE state = 'running'),
	(SELECT count(*) FROM jobs WHERE state = 'succeeded'),
	(SELECT count(*) FROM jobs WHERE state = 'dead')`

func (s *Store) Stats(ctx context.Context) (store.Stats, error) {
	var st store.Stats
	err := s.pool.QueryRow(ctx, statsSQL).Scan(&st.Ready, &st.Scheduled, &st.Running, &st.Succeeded, &st.Dead)
	return st, err
}

// Wake fires for jobs that this node made available. Other nodes find out by
// polling.
func (s *Store) Wake() <-chan struct{}          { return s.wake }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Close waits for writes in flight. No job may be completed after it.
func (s *Store) Close() {
	s.completer.close()
	s.pool.Close()
}

func (s *Store) nudge() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}
