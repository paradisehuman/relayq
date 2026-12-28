# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

relayq is a distributed job queue in Go: one binary with an HTTP API, a worker pool and an embedded dashboard. It keeps jobs in memory (single node) or in a Postgres table shared by any number of identical nodes. README.md documents the HTTP API, flags, design decisions and benchmark results.

## Commands

```sh
go run ./cmd/relayq               # one node, in memory, http://localhost:8080
docker compose up --build         # three nodes on one Postgres, ports 8080-8082

go test -race ./...               # Postgres tests are SKIPPED unless the variable below is set
go test -race ./internal/worker -run TestTimeoutCancelsTheHandler
go test -race ./internal/store/... -run 'TestContract/StaleWorkerCannotTouchAReclaimedJob'   # one contract case, both stores

# CI also runs these
go vet ./...
gofmt -l .                        # must print nothing
go run honnef.co/go/tools/cmd/staticcheck@latest ./...
go run golang.org/x/vuln/cmd/govulncheck@latest ./...
```

Postgres for tests, benchmarks and the crash test:

```sh
docker run --rm -d --name relayq-dev -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=relayq -e POSTGRES_PASSWORD=relayq postgres:16-alpine
export RELAYQ_TEST_DATABASE_URL=postgres://relayq:relayq@127.0.0.1:5432/relayq

scripts/crash-test.sh             # SIGKILLs one of three nodes mid-run, checks no job is lost
scripts/bench.sh                  # medians over ROUNDS=5 rounds; QUICK=1 skips the slow ones
```

A passing `go test` without `RELAYQ_TEST_DATABASE_URL` says nothing about the Postgres store; add `-v` to see the skips. Go tests each get their own schema (`pgtest.URL`), so they run in parallel on one server. `crash-test.sh` uses the default schema, refuses to run if it holds jobs, and leaves its own jobs behind, so it needs a fresh database each time.

## Architecture

`cmd/relayq/main.go` `serve` wires everything together: store → handlers → API → worker pool. There is no leader and nodes never talk to each other; all coordination goes through the store.

**Store contract** (`internal/store/store.go`). `memory` and `postgres` implement the same `Store` interface, and `storetest.Run` is the behavioural spec run against both. A change in store behaviour means changing the interface, both implementations and a `storetest` case.

**Claims, leases and fences.** `Claim` moves a job to running, counts the attempt and increments `fence`. Every later write by the worker (`Extend`, `Complete`, `Retry`, `Bury`, `Release`) takes a `Ref{ID, Fence}` and must return `ErrLeaseLost` unless that exact claim still holds the job. Any node's `ReapExpired` recovers jobs whose lease ran out. The attempt stays counted then, so that a job that crashes its node eventually goes dead; only `Release` (shutdown) refunds it.

**Worker pool** (`internal/worker/pool.go`). `dispatch` claims only as many jobs as it has free slots. `execute` runs the handler next to a `heartbeat` that renews the lease and deliberately stops at the job's timeout, so a handler that ignores its context still loses the job. `settle` maps the handler's error and the context's *cause* (`errTimeout`, `errShutdown`, `ErrLeaseLost`) to an outcome and retries recording it. Several contexts are intentionally detached from shutdown (`WithoutCancel`, `context.Background()`): a claim or result must not be abandoned mid-write. Shutdown order is stop claiming, drain, cancel and release, then close HTTP; the API stays up while draining so `/readyz` fails and metrics remain visible.

**Postgres store** (`internal/store/postgres`):
- Compare due times and leases with the database's `now()`, never with Go's clock.
- `Complete` goes through `completer.go`, which groups concurrent completions into one `UPDATE`; each caller still blocks until its own result is committed.
- Claims rely on `FOR UPDATE SKIP LOCKED` and the partial index on pending jobs. Keep new queries on the per-state partial indexes, since the table holds a lot of finished history.
- `Wake` only fires for jobs this node made available. Other nodes poll; `NOTIFY` was measured and rejected.
- Migrations in `migrations/*.sql` run at startup in file name order, inside one transaction, and are tracked by file name. Add a new file instead of editing an applied one.

**Adding a job field** touches `job.Job`/`job.Spec`, a new migration, `columns` and `scan` in `postgres.go`, the memory store, and the request and view types in `internal/api/types.go`.

**Job types** are registered in `handlers.Builtin`. The API accepts exactly the types in that map and rejects others with 400. Delivery is at least once, so handlers must be idempotent and return promptly when `ctx` is done. Returning an error retries; `worker.Permanent(err)` sends the job straight to the dead-letter queue. `webhook` exists only when `-webhook-hosts` is set, because the allowlist is what prevents SSRF.

**Config** (`cmd/relayq/config.go`). Each flag automatically gets a `RELAYQ_*` environment variable, and flags win.

**Dashboard** (`internal/dashboard/static`) is plain embedded JS with no build step, and a client of the public HTTP API only. Its CSP is `default-src 'self'`, so no inline scripts or styles and no external assets. Payloads and errors are untrusted text; never render them as HTML.

**Experiments** (`internal/bench/experiments_test.go`) hold raw SQL for rejected designs, which back the claims in the README. Check there and in the README's "What the experiments showed" before proposing a performance change.
