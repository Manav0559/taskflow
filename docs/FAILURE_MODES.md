# Failure modes: what taskflow guarantees and what it doesn't

This page describes what happens when things break. Each claim is marked as either
**tested** (backed by `integration/failure_test.go`, which runs real `worker`/`scheduler`
binaries against a real Postgres and SIGKILLs them) or **from the code** (reasoned from
the code, with no automated test). Defaults: `LEASE_DURATION=30s`, `POLL_INTERVAL=1s`.

## The guarantee in one paragraph

Execution is **at-least-once**, not exactly-once. A run is handed to one worker at a
time (`SELECT ... FOR UPDATE SKIP LOCKED` plus a time-bounded lease). If that worker
dies, hangs or loses the database for longer than the lease, the run is reclaimed and
executed again. Every write a worker makes to a run is fenced by its lease (worker
ID + attempt number), so a stale worker can never overwrite the new owner's state in
Postgres. Fencing protects **taskflow's own state**, not your handler's side effects:
an HTTP call or email sent by the dead worker has already happened. Handlers with
external side effects must be idempotent, keyed on `run.ID`, which stays the same
across all attempts of a run.

## Worker crash (process killed, OOM, node lost)

- **What happens** (tested, `TestWorkerKilledMidLease_RunIsReleasedAndCompletes`):
  nothing reports the crash. The run stays `running` and `leased_by` the dead worker
  until `lease_expires_at`. Every worker runs a janitor every `5 × POLL_INTERVAL` that
  returns expired runs to `pending`. The next polling worker leases the run again with
  `attempt + 1`.
- **Recovery bound:** at most `LEASE_DURATION + 5×POLL_INTERVAL + POLL_INTERVAL` after
  the crash, which is ≤ 36 s with the defaults. In the test (lease 3 s, poll 100 ms) the
  run was re-leased 82 ms after its lease expired.
- **Attempts:** a crash consumes an attempt. If the crashed attempt was the last one
  allowed, the janitor dead-letters the run (reason `lease expired after max attempts`)
  instead of requeueing it (tested, `TestCrashLoopingRunIsDeadLettered`). Before this
  fix, a job that crashed its worker every time was retried forever.
- **Long jobs aren't mistaken for dead ones** (tested, `TestLongRunningJobKeepsItsLease`):
  while a handler runs, the worker extends its lease every `LEASE_DURATION/3`. Before
  this fix nothing renewed the lease, so any job longer than 30 s was executed twice,
  concurrently.
- **Graceful shutdown (SIGTERM)** (from the code): there is no drain. The handler's
  context is cancelled, and the follow-up `FailRun` uses that same cancelled context,
  so the write fails. The run is recovered by lease expiry, exactly as in a crash.
  Improvement not made: stop leasing on SIGTERM, let in-flight handlers finish within
  a grace period, and record outcomes on a fresh context.

## Database restart or outage

From the code; no automated test restarts Postgres.

- **Committed state is durable.** Every state transition is a committed transaction:
  lease, complete, fail, requeue, dead-letter, promote. A transaction in flight during
  the crash rolls back. For example, a `LeaseNextRun` that hadn't committed leaves the
  run `pending`.
- **Workers:** `LeaseNextRun` errors are logged and retried every poll interval, and
  pgxpool reconnects by itself. A handler that is already running keeps going, but its
  lease renewals fail. If the outage outlasts the lease, its `lease_expires_at` (a DB
  timestamp) is in the past when Postgres returns. The run is reclaimed, and the
  original worker learns this on its next renewal or write (`ErrLeaseLost`), cancels
  the handler and discards the result. So **an outage longer than `LEASE_DURATION` can
  cause duplicate execution**. If a `CompleteRun` itself fails because the DB is down,
  the result is lost and the run is re-executed after lease expiry.
- **Scheduler:** every session ends with the restart, so the advisory lock is released.
  Each replica's next tick pings its lock connection, sees it is dead, reconnects and
  calls `pg_try_advisory_lock`. One wins. Promotion pauses for the whole outage plus
  up to one `POLL_INTERVAL`.
- **Missed cron ticks** collapse into one run, not a backfill storm: the next fire time
  is computed from the last `scheduled_at`, so after a 10-minute outage a `* * * * *`
  job gets one run immediately, then continues on schedule.
- **API:** returns 5xx during the outage. Clients should retry `POST /v1/jobs` with an
  `idempotency_key` so the retries don't create duplicate jobs.

## Network partition

From the code, except where marked tested.

- **Worker ↔ Postgres:** this is the worker-crash case, except the worker is still
  alive and its handler keeps running. Another worker re-executes the run after lease
  expiry, so **two executions can overlap in time**. When the partition heals, the
  original worker's next renewal returns `ErrLeaseLost` and its handler is cancelled.
  If it finished first, its write is rejected (tested,
  `TestStaleLeaseHolderCannotOverwriteRun`). Not implemented: having the worker cancel
  its handler by itself once renewals have failed for a whole lease period. That would
  shorten the overlap window, but can't remove it.
- **Scheduler leader ↔ Postgres, with a clean disconnect** (RST/FIN, process killed,
  connection terminated): the backend session ends, the lock is released, and a
  standby takes over within about one `POLL_INTERVAL`. Tested,
  `TestSchedulerLeaderFailover`: takeover in 204 ms with a 200 ms poll.
- **Scheduler leader ↔ Postgres, silent partition** (packets dropped, no RST): the
  Postgres backend that holds the lock doesn't know its client is gone. It keeps the
  lock until TCP keepalive gives up. With stock settings (`tcp_keepalives_idle=0`, so
  the OS default, which is 2 h on Linux) that can take **hours**, and no other replica
  can become leader in that time. This costs availability, not safety: the partitioned
  leader can't reach the DB to promote anything either. Mitigation (not configured
  in this repo): set `tcp_keepalives_idle`/`_interval`/`_count` on the server, or
  `tcp_user_timeout`, so dead sessions are detected in seconds.
- **Split brain:** an old leader can still be inside `PromoteOnce` while the new
  leader starts. `HasActiveRun` followed by `CreateRun` is not atomic, so both could
  insert a run for the same job. Migration `0002` adds a partial unique index ("one
  active run per job"), and the losing insert gets `ErrActiveRunExists`. Tested,
  `TestSplitBrainPromotersCannotDoubleFire`: 8 concurrent promoters over 100 jobs
  produced 8 runs per job before the index, and exactly 1 after.

## Duplicate delivery

- **Within one lease:** two workers can't hold the same run at once. `SKIP LOCKED`
  makes the claim atomic, and the claim increments `attempt`.
- **Across leases:** after lease expiry the same run can be executed again by another
  worker, or by the same worker under a new attempt. This is the at-least-once part.
  Every execution gets the same `run.ID` and a larger `run.Attempt`.
- **Fencing** (tested): `ExtendLease`, `MarkRunning`, `CompleteRun`, `FailRun` and
  `MarkDead` only apply if `(leased_by, attempt)` still matches and the run is still in
  flight. Otherwise they return `ErrLeaseLost`. The attempt number is part of the token,
  so an old grant to the same worker ID is rejected too. Without this, a stale
  `FailRun(requeue=true)` could flip a succeeded run back to `pending` and run it a
  third time.
- **Not provided:** deduplication of handler side effects. `jobs.idempotency_key` only
  deduplicates *job creation* (`POST /v1/jobs`), despite what the comment in
  `migrations/0001_init.sql` suggests. Make side effects idempotent on `run.ID`: an
  upsert keyed on it, an idempotency key header on the outgoing call, or a "processed
  runs" table written in the same transaction as the effect.

## Clock skew

- **Leases, expiry, backoff and reclaim use only the database clock** (`now()` inside
  SQL), so skew between worker hosts doesn't matter (from the code; the crash test's
  recovery bound is likewise computed only from DB timestamps). The renewal
  interval and handler timeout use the worker's monotonic clock, which only measures
  durations, so skew doesn't affect them.
- **Promotion uses the scheduler's clock** (from the code). `PromoteOnce` computes
  "is this cron job due" with Go's `time.Now()` and writes that as `scheduled_at`.
  Workers only lease runs whose `scheduled_at <= now()` (DB clock). If the scheduler
  runs ahead of the DB by Δ, new runs wait Δ before they can be leased. If it runs
  behind, cron jobs fire Δ late. During a failover between two schedulers whose clocks
  disagree, the next cron fire can move by the difference between them. Skew can't
  cause a double-fire: the one-active-run index blocks it. Fix if it matters: use the
  DB's `now()` for `scheduled_at` and the due check.
- **JWT `exp`/`iat`** are checked against the API host's clock with no leeway, so a
  minting host that is ahead can produce tokens that are briefly "not yet valid".

## Other limits worth knowing

- **One Postgres primary:** queue, leader election and state all live there. Its
  availability is the system's availability, and its write throughput caps the lease
  rate. The read replica only serves API reads.
- **Promoter scan:** each tick scans at most 10,000 active jobs (`listActiveJobsLimit`),
  with several queries per job. That is fine at this scale, and the first thing to
  rework at a larger one.
- **Upgrading onto a database that already has duplicates:** migration `0002`'s
  unique index can't be built if some job already has two active runs (the bug it
  prevents). Every service runs migrations at startup and exits on failure, so such a
  deployment would crash-loop until the duplicates are cleaned up by hand. Fresh
  databases and CI are unaffected.
- **Crash between `FailRun(requeue=false)` and `MarkDead`:** these are two separate
  statements. A crash in between leaves the run `failed` with no dead-letter row, and
  the janitor only scans `leased`/`running` runs, so nothing picks it up. This was
  there before this change; the fix is to make the two writes one transaction.
- **Lost-result window:** a handler can finish and then fail to record its result (DB
  blip, crash between return and commit). The run is then re-executed. That is
  inherent to at-least-once delivery.

## Interview questions, answered

**1. What happens when a worker dies mid-job?**
Nothing reports it. The run stays `running` until its lease expires (30 s by default).
A janitor on every live worker requeues expired runs every 5 s, and the next poll
leases the run again with `attempt+1`. Worst case is about 36 s. The integration test
SIGKILLs a real worker process and measures the re-lease at ~80 ms after expiry. The
job's side effect ran twice: that's at-least-once delivery, and I say so rather than
calling it exactly-once.

**2. Is it exactly-once?**
No, at-least-once. Exactly-once *execution* of arbitrary side effects needs the effect
and the "done" marker to commit atomically, which a scheduler can't do for an HTTP
call. What taskflow does guarantee: one lease holder at a time, fenced writes (a
zombie can't corrupt state), at most one active run per job, and a stable `run.ID` for
handlers to deduplicate on. Effectively-once = at-least-once + idempotent handlers.

**3. How do you stop a slow worker and a new worker from both "owning" a run?**
Two mechanisms. First, lease renewal: a live worker extends its lease every lease/3,
so it isn't reclaimed in the first place. Second, fencing tokens: every write includes
`(worker_id, attempt)` in its WHERE clause, and `attempt` is bumped on every grant, so
the stale owner's writes affect 0 rows and it gets `ErrLeaseLost`. When renewal sees
`ErrLeaseLost`, it cancels the handler's context.

**4. What's your p99?**
For job submission (`POST /v1/jobs`): p50 4.5–4.9 ms, p95 8–10 ms, p99 23–28 ms, at
2.5–2.8k req/s with 20 closed-loop VUs. That's three runs on an M2 laptop with k6,
the API and Postgres on the same machine, so it's limited by the laptop. I haven't
profiled the p99 tail; my working guess is CPU contention between the co-located
processes plus the WAL flush on every commit, and I'd confirm it with
`pg_stat_statements` and a Go CPU/block profile. Submit-to-start
latency is a different number, dominated by the 1 s poll intervals: roughly 0–2 s.

**5. How does leader election work, and what's the failover time?**
Each scheduler replica holds a dedicated connection and calls `pg_try_advisory_lock`
on every tick. The lock is session-scoped, so if the leader process dies, Postgres
releases it when the session ends, and the next standby tick wins. Measured: 204 ms
takeover with a 200 ms poll, so about one poll interval. The catch is a silent
partition: the lock is only released when TCP keepalive notices, which by default can
take hours. That needs server keepalive tuning.

**6. Can two schedulers ever double-fire a job?**
Leader election makes it rare, but there's a window during failover where the old
leader is still mid-pass. The test that runs 8 promoters concurrently produced 8 runs
per job before I added a partial unique index, `job_runs(job_id) WHERE status IN
(pending, leased, running)`. Now the database refuses the duplicate, so correctness
doesn't depend on the lock.

**7. What about a job that crashes every worker that runs it (a poison pill)?**
It never returns an error, so the normal "attempts exhausted → dead-letter" path never
runs. Originally it was retried forever. Now the janitor checks `attempt >=
max_attempts` when it reclaims an expired lease and dead-letters the run instead,
atomically in one statement. A test kills two workers in a row on a `max_attempts=2`
job and asserts it ends `dead` with exactly 2 executions.

**8. Why Postgres as the queue instead of Kafka/SQS, and where does it break?**
The scheduler already needs transactional state for DAG dependencies, and with one
store, leasing, state changes and dead-lettering are all ACID together. `SKIP LOCKED`
gives contention-free claiming. It breaks on write throughput and on vacuum pressure
from churn on hot rows: every lease, renewal and completion is a row update on one
primary. At high scale I'd partition the queue table, batch leases, or move dispatch
to a log (Kafka) and keep Postgres for metadata. Then I'd need outbox-style handoff
between the two.
