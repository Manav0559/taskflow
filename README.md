# taskflow

taskflow is a distributed job scheduler written in Go. Clients submit one-shot or
cron-recurring jobs — optionally depending on other jobs to form a DAG — through a
JWT-authenticated REST API. A leader-elected scheduler continuously promotes jobs that
are due and whose dependencies have succeeded into pending runs, and a fleet of workers
leases those runs, executes them, and retries with exponential backoff before
dead-lettering permanently failed attempts.

## Architecture

```mermaid
flowchart LR
    Client -->|REST + JWT bearer token| API[API service]
    API --> PG[(Postgres)]
    Scheduler["Scheduler<br/>(leader-elected)"] --> PG
    Worker["Worker fleet"] --> PG

    Prometheus -->|scrape /metrics| API
    Prometheus -->|scrape /metrics| Scheduler
    Prometheus -->|scrape /metrics| Worker
    Grafana -->|query| Prometheus
```

Postgres is both the system of record for job/run metadata *and* the queue: workers
claim runs with `SELECT ... FOR UPDATE SKIP LOCKED` instead of a separate broker, and
the scheduler's leader election uses a Postgres advisory lock instead of a separate
consensus system. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for why, and the
trade-offs that come with it.

## Quickstart

No local setup at all: open this repo in a free [GitHub Codespace](https://github.com/features/codespaces)
(`.devcontainer/devcontainer.json` is already configured with Go + Docker-in-Docker)
and run the command below there.

```bash
docker compose up --build
```

This brings up Postgres, the `api`, `worker`, and `scheduler` binaries (each running
migrations on startup), plus Prometheus (`:9093`) and Grafana (`:3000`). The API listens
on `:8080`.

### Getting a token

There is no login endpoint — `api` is a single shared-admin-secret service (see
`internal/api/auth.go`). Any HS256 JWT signed with the `JWT_SECRET` the API was started
with (the docker-compose default is `dev-secret-change-me`) is accepted as
`Authorization: Bearer <token>`; the token's subject/claims aren't checked against
anything beyond signature and expiry. For local dev, mint one with the bundled dev
tool (a thin wrapper around `api.MintToken`):

```bash
export TOKEN=$(go run ./scripts/mint-token)   # -secret defaults to $JWT_SECRET, else the compose default
```

### Submit a job, check its status, list its runs

```bash
# Submit a one-shot job
curl -s -X POST localhost:8080/v1/jobs \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name": "echo", "payload": {"hello": "world"}}' | tee /tmp/job.json

JOB_ID=$(jq -r .id /tmp/job.json)

# Poll status
curl -s localhost:8080/v1/jobs/$JOB_ID -H "Authorization: Bearer $TOKEN"

# List its runs once the scheduler has promoted and a worker has picked it up
curl -s localhost:8080/v1/jobs/$JOB_ID/runs -H "Authorization: Bearer $TOKEN"
```

The `worker` binary registers three example handlers keyed by job `name`: `echo`
(returns the payload unchanged), `sleep` (sleeps `payload.seconds`, useful for
exercising the timeout/retry path), and `http_call` (makes an HTTP request described by
`payload.url`/`payload.method`).

Full endpoint reference: [docs/API.md](docs/API.md).

## Performance (measured, not claimed)

`POST /v1/jobs` (authenticated, validated, one insert transaction) measured with the
repo's own k6 script, three back-to-back runs on 2026-12-24:

| Run | Requests | Throughput (avg over 75 s) | p50 | p95 | p99 | max | Errors |
|---|---|---|---|---|---|---|---|
| 1 | 200,185 | 2,669 req/s | 4.91 ms | 8.33 ms | 23.03 ms | 330.8 ms | 0 |
| 2 | 208,299 | 2,777 req/s | 4.47 ms | 8.57 ms | 27.88 ms | 309.5 ms | 0 |
| 3 | 190,971 | 2,546 req/s | 4.86 ms | 10.15 ms | 24.36 ms | 207.7 ms | 0 |
| **Range** | | **2.5k–2.8k req/s** | **4.5–4.9 ms** | **8.3–10.2 ms** | **23–28 ms** | | **0 %** |

**Exact command:** `RUNS=3 ./loadtest/run_bench.sh`. It starts a throwaway
`postgres:16-alpine` container (stock config, no volume), builds and runs the `api`
binary natively with `RATE_LIMIT_RPS=1000000 RATE_LIMIT_BURST=1000000` (the limiter
is raised so it doesn't cap the measurement; its enforcement is measured separately
in [VERIFICATION.md](docs/VERIFICATION.md#rate-limiter-enforcement-under-real-concurrent-load)),
and runs `k6 run --summary-trend-stats="avg,min,med,p(90),p(95),p(99),max" loadtest/api_smoke.js`.
The script ramps 0→20 VUs over 30 s, holds 20 VUs for 30 s, and ramps down over 15 s,
with no think time. Raw k6 summaries: `loadtest/results/run{1,2,3}.txt`.

**Hardware and settings:** MacBook Air M2 (`Mac14,2`, 8 cores, 8 GB RAM), macOS 26.1,
Go 1.26.5, k6 v2.1.0, Postgres in OrbStack (Docker engine 29.4, ~4 GB VM). k6, the API and Postgres all ran
on the same laptop. No Redis, no read replica, tracing off, one API process with
pgxpool defaults. Measured at commit `c6a090a`; the API write path is unchanged
since then.

**How to read these numbers:**
- They are limited by the laptop. The load generator, API and database share 8
  cores, Postgres runs inside OrbStack's Linux VM, and another process was using
  about one core the whole time (load average ≈ 6). Run 3 was ~8 % slower than
  run 2 for no reason in the code. Treat this as "a few thousand writes per second
  on one node, single-digit-ms median", not as a capacity figure.
- The p99 (23–28 ms) is about 3× the p95. Not profiled; the likely causes are CPU
  contention between the three co-located processes and the per-request commit
  (WAL flush). The ~200–330 ms max values are isolated outliers among ~200k requests
  per run, also not profiled.
- Throughput is averaged over the whole 75 s, ramps included, so the steady
  20-VU rate is higher than the number shown.
- The API logs one line per request, which here produced ~95 MB of log for the
  three runs. That cost is included in the numbers.
- This measures **job submission latency only**. It does not measure
  submit-to-completion latency, which is dominated by polling: the promoter ticks
  every `POLL_INTERVAL` (default 1 s) and idle workers poll every `POLL_INTERVAL`,
  so expect roughly 0–2 s from submit to execution start with the defaults.
- An earlier run recorded in VERIFICATION.md (1,739 req/s, p95 16.9 ms) used the
  docker-compose stack, where the API runs in a container with Redis/replica/tracing
  enabled. It is a different setup, so the two numbers are not directly comparable.

## Failure behaviour (tested)

`integration/failure_test.go` builds the real `worker` and `scheduler` binaries,
runs them as subprocesses against a fresh Postgres database per test, and kills them
with SIGKILL partway through. It runs in CI (the `integration` job) and locally with
`DATABASE_URL=... go test ./integration/ -race -v`:

| Scenario | What the test proves | Measured (lease 3 s, poll 100–200 ms) |
|---|---|---|
| Worker SIGKILLed mid-execution | Run is reclaimed after lease expiry, re-leased by another worker, completes once; side effect ran twice (**at-least-once**) | re-leased 82 ms after lease expiry; succeeded 3.1 s after the kill |
| Job longer than its lease | Lease is renewed every lease/3; never reclaimed, runs exactly once | handler 3.5× lease, 1 execution |
| Poison job that crashes every worker | Dead-lettered when the final attempt's lease expires, not retried forever | 2 attempts, then `dead` |
| Stale worker writes after losing its lease | Every write is rejected (`ErrLeaseLost`) by the (worker, attempt) fencing token | 7 stale write types rejected |
| Handler errors | Requeued with 2^attempt s backoff on the same run row; dead-lettered on the last attempt | ≥ 2 s gap observed |
| Scheduler leader SIGKILLed | Standby acquires the advisory lock and resumes promoting | takeover 204 ms (poll 200 ms) |
| Two schedulers promoting at once (split brain) | Database allows only one active run per job | 8 concurrent promoters → 1 run per job |

What is and isn't guaranteed, including DB restarts, network partitions and clock
skew: [docs/FAILURE_MODES.md](docs/FAILURE_MODES.md).

## What this project demonstrates

- **REST API design** — resource-oriented routes, input validation, idempotent create,
  consistent JSON error shapes (`internal/api/handlers.go`, `internal/api/router.go`)
- **Postgres-as-queue** — `SELECT ... FOR UPDATE SKIP LOCKED` for lease claiming instead
  of a second broker (`internal/store/postgres.go: LeaseNextRun`)
- **Read replica** — a real streaming Postgres hot standby (bootstrapped via
  `pg_basebackup`), with pure-read API queries routed to it opt-in via
  `REPLICA_DATABASE_URL`; writes and leasing always stay on the primary
  (`docker/Dockerfile.postgres-replica`, `internal/store/postgres.go: EnableReadReplica`)
- **Leader election via advisory locks** — `pg_try_advisory_lock` gates which scheduler
  replica promotes (`internal/lock`)
- **DAG dependency resolution** — jobs can depend on other jobs; promotion checks that
  every dependency's latest run succeeded (`internal/scheduler/schedule.go`)
- **Cron parsing** — `robfig/cron` standard expressions, anchored to last-scheduled or
  creation time (`internal/scheduler/schedule.go: NextRunDue`)
- **Retry/backoff and dead-lettering** — exponential backoff capped at 5 minutes,
  attempts-exhausted runs land in `dead_letters` (`internal/worker/pool.go`)
- **Crash recovery** — lease expiry + a janitor loop reclaims runs orphaned by a dead
  worker (`internal/worker/janitor.go`)
- **JWT auth** — shared-secret HS256 bearer tokens (`internal/api/auth.go`)
- **Hand-rolled rate limiting** — per-IP in-memory token bucket, no external dependency
  (`internal/api/ratelimit.go`)
- **Redis cache-aside layer** — caches job/run reads with stampede protection
  (singleflight) and real invalidation on writes, opt-in via `REDIS_ADDR`
  (`internal/cache/`)
- **Observability** — Prometheus metrics from all three services, scraped and graphed
  via Grafana (`docker/prometheus/prometheus.yml`); OpenTelemetry distributed tracing
  via a bundled Jaeger, instrumenting every HTTP request and every Postgres query
  automatically (`internal/tracing/`, `internal/store/tracing.go`)
- **Infra as code** — Docker Compose for local dev, Kubernetes manifests (applied and
  verified against a real cluster, HPAs scaling on real metrics-server readings —
  see [VERIFICATION.md](docs/VERIFICATION.md#kubernetes)), Terraform for AWS
  (ECS/RDS/ALB), and a GitHub Actions CI pipeline (`k8s/`, `terraform/`,
  `.github/workflows/ci.yml`)

Read more: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) (design decisions and
trade-offs), [docs/API.md](docs/API.md) (endpoint reference),
[docs/VERIFICATION.md](docs/VERIFICATION.md) (real load test numbers, rate-limit
enforcement, and a crash-recovery chaos test — not just claims), and
[docs/DEVLOG.md](docs/DEVLOG.md) (how this was built).
