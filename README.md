# relayq

[![CI](https://github.com/paradisehuman/relayq/actions/workflows/ci.yml/badge.svg)](https://github.com/paradisehuman/relayq/actions/workflows/ci.yml)

A distributed job queue in Go. Clients submit jobs over HTTP, and workers run them with timeouts, retries and
scheduling. One binary holds the API, the workers and a dashboard. Run it alone with jobs in memory, or run several
nodes against one Postgres database.

![Three nodes work through 150 jobs. Four webhook jobs fail, land in the dead-letter queue, and succeed after being requeued.](docs/demo.gif)

- **Retries** with exponential backoff and jitter, then a **dead-letter queue** you can inspect and requeue from
- **Scheduling** by delay or absolute time, a **timeout** for every attempt, and **idempotency keys** for safe resubmission
- **Crash recovery**: if a node dies, its jobs go back to the queue when their leases expire
- **Graceful shutdown**: running jobs get time to finish, and the rest are handed back
- **Webhook jobs**, so services in any language can do the work
- **Prometheus metrics** and health endpoints

## Quick start

One node, jobs in memory:

```sh
go run ./cmd/relayq
```

Three nodes sharing Postgres, with dashboards on ports 8080, 8081 and 8082:

```sh
docker compose up --build
```

Submit a job that fails twice before it succeeds, and watch it at <http://localhost:8080>:

```sh
curl localhost:8080/v1/jobs -H 'Content-Type: application/json' \
  -d '{"type": "flaky", "payload": {"failures": 2}}'
```

## Architecture

```mermaid
flowchart LR
    client([Clients]) -- "POST /v1/jobs" --> api1 & api2
    subgraph node1 [relayq node 1]
        api1[HTTP API + dashboard]
        pool1[Worker pool]
        reaper1[Reaper]
    end
    subgraph node2 [relayq node 2]
        api2[HTTP API + dashboard]
        pool2[Worker pool]
        reaper2[Reaper]
    end
    api1 & api2 -- enqueue --> pg[(Postgres<br>jobs table)]
    pool1 & pool2 -- "claim, renew lease, record result" --> pg
    reaper1 & reaper2 -- "recover expired leases" --> pg
    pool1 & pool2 -- webhook jobs --> ext([Your services])
```

Every node is identical and there is no leader. Nodes never talk to each other, only to Postgres.

```mermaid
stateDiagram-v2
    [*] --> pending: enqueue
    pending --> running: claimed once due
    running --> succeeded: handler returns nil
    running --> pending: failed, attempts left (after backoff)
    running --> pending: node shut down or lease expired
    running --> dead: out of attempts, or a permanent error
    dead --> pending: requeue
    succeeded --> [*]: pruned after 24h
```

| Package | Job |
|---|---|
| `internal/store` | The storage contract, with `memory` and `postgres` implementations. One test suite runs against both. |
| `internal/worker` | Claims jobs, runs handlers, renews leases, records results, drains on shutdown. |
| `internal/handlers` | The built-in job types. Add yours here. |
| `internal/api`, `internal/dashboard` | HTTP API and the embedded web page. |
| `internal/metrics` | Prometheus metrics. |

## API

| Request | |
|---|---|
| `POST /v1/jobs` | Submit a job. `201` if created, `200` if the idempotency key already exists. |
| `GET /v1/jobs?state=&type=&limit=&before=` | List jobs, newest first. Pass `next_before` as `before` for the next page. |
| `GET /v1/jobs/{id}` | One job. |
| `POST /v1/jobs/{id}/requeue` | Give a dead job a fresh set of attempts. |
| `DELETE /v1/jobs/{id}` | Remove a job that is not running. |
| `GET /v1/stats` | Job counts by state. |
| `GET /healthz`, `/readyz`, `/metrics` | Liveness, readiness (fails while draining), Prometheus. |

Only `type` is required:

```json
{
  "type": "webhook",
  "payload": {"url": "https://hooks.example.com/orders", "body": {"order": 1001}},
  "delay": "10m",
  "timeout": "30s",
  "max_attempts": 5,
  "idempotency_key": "order-1001"
}
```

Use `run_at` with an RFC 3339 time instead of `delay` for an absolute time.

### Job types

| Type | Payload | |
|---|---|---|
| `webhook` | `{"url": …, "body": …}` | POSTs `body`. `408`, `429`, `5xx` and network errors are retried; other failures go straight to the dead-letter queue. Off until you list the allowed hosts in `-webhook-hosts`. |
| `echo` | anything | Logs the payload at debug level. |
| `sleep` | `{"ms": 500}` | Waits. |
| `flaky` | `{"failures": 2}` | Fails that many times, then succeeds. |

To add one in Go, register a function in [`handlers.go`](internal/handlers/handlers.go). Return an error to retry, or
`worker.Permanent(err)` to give up at once:

```go
"resize": func(ctx context.Context, j job.Job) error { … }
```

**Delivery is at least once.** A node can finish a job and die before recording it, and the job then runs again. Make
handlers idempotent. Webhooks carry a `Relayq-Job-Id` header that receivers can use to spot repeats.

## Configuration

Every flag also has an environment variable: `-database-url` is `RELAYQ_DATABASE_URL`. `relayq -h` lists them all.

| Flag | Default | |
|---|---|---|
| `-addr` | `127.0.0.1:8080` | Listen address |
| `-database-url` | | Postgres URL. Without one, jobs live in memory and are lost on exit |
| `-concurrency` | `10` | Jobs to run at once; `0` serves only the API |
| `-max-attempts`, `-job-timeout` | `5`, `30s` | Defaults for jobs that do not set their own |
| `-backoff-base`, `-backoff-max` | `1s`, `5m` | Longest wait before the first retry, and before any retry |
| `-lease` | `30s` | How long a silent node keeps its jobs |
| `-drain-timeout` | `25s` | How long running jobs may finish on shutdown |
| `-poll-interval` | `200ms` | How often an idle node looks for work |
| `-retention` | `24h` | How long to keep succeeded jobs |

relayq has **no authentication**. It listens on localhost by default. Put it behind something that authenticates
before you expose it.

## Design decisions

**Postgres as the queue.** `SELECT … FOR UPDATE SKIP LOCKED` lets many nodes claim different rows without waiting for
each other. Redis would be faster, but Postgres commits a job durably, supports ad-hoc queries, and is often already
there.

**Leases with fencing tokens.** A claimed job has a lease that its node keeps renewing. If the node dies, any other
node puts the job back once the lease expires. A slow node may wake up *after* that, though, and report a result for a
job someone else now owns. So each claim increments a `fence` number, and every update must present the current one. A
stale worker gets "lease lost" instead of overwriting the new result.

**An attempt counts when it starts.** If attempts were counted on failure, a job that crashes the whole process would
never use one up and would crash node after node. Counted at claim time, it ends up in the dead-letter queue. A clean
shutdown refunds the attempt, because the job did nothing wrong.

**Timeouts that hold even when ignored.** Go cannot kill a goroutine, so a handler that ignores its context would hold
its job forever. The lease stops being renewed at the timeout, so the job moves on even if the handler does not. The
stuck handler still occupies its slot until the process restarts.

**Claim only what can start now.** A node claims as many jobs as it has free workers and never buffers extra. A claimed
job is always running, not waiting on a busy node while another sits idle.

**The database's clock decides.** Due times and leases are compared using Postgres's `now()`, so nodes with skewed
clocks agree.

**Unknown job types are refused.** A typo in `type` returns `400` instead of creating a job that waits forever.

## Benchmarks

Medians of 5 runs on an Apple M1 Pro (10 cores, 16 GB) in everyday use, not an isolated test machine. Postgres 16 ran
in Docker Desktop on the same machine with default settings, including `synchronous_commit = on`. Jobs do nothing, so
this measures the queue's own overhead. Expect different absolute numbers elsewhere; the ratios are the useful part.

| | In memory | Postgres |
|---|---|---|
| Submit over HTTP, 50 clients | 63,000 jobs/s (p99 2.9 ms) | 7,800 jobs/s (p99 24 ms) |
| Work off a backlog, 1 node, 10 workers | 254,000 jobs/s | 3,800 jobs/s |
| Work off a backlog, 1 node, 50 workers | | 11,000 jobs/s |
| Work off a backlog, 3 nodes, 50 workers each | | 21,000 jobs/s |

On an idle queue, the node that accepted a job starts it in about 7 ms (median). Any other node notices within its
200 ms poll interval.

### What the experiments showed

**`NOTIFY` for instant wake-ups: rejected.** Announcing each job with `pg_notify` would let other nodes react at once
instead of polling. It cut submissions from 12,900 to 4,000 jobs/s, because Postgres serialises commits that notify.
Nodes poll instead, and a node wakes itself for jobs it accepted.

**Recording each success separately: replaced.** While one write is in flight, further successes now gather and share
the next. The two builds were run alternately:

| | Separate | Grouped |
|---|---|---|
| 1 node, 10 workers | 4,100 jobs/s | 4,200 jobs/s |
| 1 node, 50 workers | 8,900 jobs/s | 12,100 jobs/s |
| 3 nodes, 50 workers each | 10,800 jobs/s | 23,300 jobs/s |

At 10 workers the difference is noise: too few jobs finish at once to share a write. Raw SQL suggested a 12× gain with
batches of 50, and the full system got about 2×, because claiming then becomes the limit.

**A plain index on the due time: rejected.** With a million finished jobs in the table, claims ran at 48/s, because each
one scanned past the whole history. An index covering only pending jobs managed 5,100/s.

**`FOR UPDATE` without `SKIP LOCKED`: rejected.** With 10 claimers it halved throughput, from 6,300 to 3,000 jobs/s.

**Measuring once: a mistake.** Early single runs varied up to 10× with whatever else the laptop was doing, and one made
a good index look broken. [`scripts/bench.sh`](scripts/bench.sh) therefore repeats whole rounds and prints medians with
their range.

```sh
RELAYQ_TEST_DATABASE_URL=postgres://… scripts/bench.sh
```

## Limitations

- No recurring (cron) jobs, priorities or job dependencies.
- The in-memory store has no size limit and serves one node.
- Counting succeeded jobs gets slower as they pile up. Counts are cached for a second; lower `-retention` if it matters.

## Development

```sh
docker run --rm -d --name relayq-dev -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=relayq -e POSTGRES_PASSWORD=relayq postgres:16-alpine
export RELAYQ_TEST_DATABASE_URL=postgres://relayq:relayq@127.0.0.1:5432/relayq

go test -race ./...     # without the variable, the Postgres tests are skipped
scripts/crash-test.sh   # kills one of three nodes mid-run and checks that no job is lost
```

## License

[MIT](LICENSE)
