# Architecture

This document explains how perdure works and why each piece is the way it is. It describes version 0.1.

## The problem

A web request should not wait for an email to be sent or a video to be encoded. The usual answer is to write down "send this email" somewhere durable and let another process do it. That other process can crash, hang, lose its network connection or be redeployed at any moment. A job system has to make sure that the work is still done, and to be honest about when it might be done twice.

perdure keeps everything in PostgreSQL. That removes a moving part, and it gives one property no external queue can give: a job can be enqueued in the same transaction as the data it belongs to.

## The parts

| Module | What it does |
|---|---|
| `store.py` | Every SQL statement. Nothing else talks to the database. |
| `worker.py` | Claims jobs, runs them on a thread pool, heartbeats, rescues. |
| `app.py` | The task registry, `enqueue`, and `current_job()`. |
| `retry.py` | The backoff arithmetic. |
| `migrations.py`, `sql/` | Versioned schema changes. |
| `cli.py` | The `perdure` command. |

## The jobs table

A job is one row for its whole life. The columns that matter most:

| Column | Meaning |
|---|---|
| `state` | `queued`, `running`, `succeeded`, `dead` or `cancelled` |
| `run_at` | Earliest time the job may be claimed. Delays and retry backoff both use it. |
| `attempt` | How many times the job has been claimed. Also the fencing token. |
| `max_attempts` | When `attempt` reaches this and the attempt fails, the job is `dead`. |
| `locked_by`, `lease_expires_at` | The lease: which worker holds the job, and until when. |
| `idempotency_key` | Unique when present. |
| `errors` | One entry per failed attempt, with message and traceback. |

Two decisions are worth explaining.

**One `queued` state, not three.** Some queues have separate states for "scheduled for later", "waiting to be retried" and "available now", and a background process that moves rows between them. Here a job that is due and a job that is not are both `queued`; the claim query simply ignores rows whose `run_at` is in the future. There is no promotion step that can fall behind.

**The database enforces the lease invariant.** A check constraint says a row has a lease owner exactly when it is `running`. A bug in the Python code that broke this would fail loudly in the database instead of leaving a corrupt row.

## Enqueueing

`enqueue` is a single `INSERT`. With an idempotency key it becomes `INSERT ... ON CONFLICT DO NOTHING`: if the key is taken, nothing is inserted and the existing job is read back and returned.

The key is checked against all jobs, finished ones included. "Charge order 1001" must not run a second time just because the first run has already succeeded.

When the caller passes its own connection, the insert joins the caller's transaction. perdure never commits or rolls back a connection it was given.

## Claiming

```sql
WITH next AS (
    SELECT id FROM perdure_jobs
    WHERE state = 'queued' AND queue = ANY($queues) AND run_at <= now()
    ORDER BY priority DESC, run_at, id
    LIMIT $n
    FOR UPDATE SKIP LOCKED
)
UPDATE perdure_jobs AS j
SET state = 'running', attempt = j.attempt + 1,
    locked_by = $worker, lease_expires_at = now() + $lease, started_at = now()
FROM next WHERE j.id = next.id
RETURNING j.*
```

`FOR UPDATE SKIP LOCKED` is what makes a table usable as a queue. Without it, two workers that both want "the first queued row" either block each other or receive the same row. With it, the second worker steps over the rows the first one has locked and takes the next ones.

The whole claim is one statement. There is no moment at which a job is selected but not yet marked as running.

## Leases, heartbeats and rescue

A worker cannot tell the database "I have crashed". So ownership is made temporary: a claim grants a **lease** that ends at `lease_expires_at`. A healthy worker keeps extending the leases of its running jobs; this is the **heartbeat**. By default the lease is 30 seconds and the heartbeat goes out every 10, so a single lost heartbeat does no harm.

When a worker dies, its heartbeats stop and its leases run out. Every worker periodically runs the **rescue** statement, which finds `running` rows with an expired lease and puts them back to `queued` (or to `dead`, if that was the last attempt). The rescue uses `SKIP LOCKED` too, so many workers can run it at the same moment.

The lost attempt counts as a failure. If it did not, a job that crashes its worker every time, say by exhausting memory, would circulate for ever and take a worker down on each pass.

The lease length is a trade-off, and the right value depends on the deployment:

- A short lease recovers from a crash quickly.
- A long lease tolerates a longer stall. A worker that is merely slow (a garbage collection pause, a network hiccup) looks exactly like a dead one once its lease expires, and then its job runs twice.

## Fencing

Leases alone are not enough. Consider:

1. Worker A claims a job (attempt 1) and then freezes for a minute.
2. The lease expires. The job is rescued.
3. Worker B claims it (attempt 2) and starts working.
4. Worker A wakes up, finishes, and reports success.

If A's report were accepted, the job would be marked `succeeded` while B is still in the middle of it, and B's later report would be lost or would resurrect a finished job.

Every statement that ends an attempt therefore carries a condition:

```sql
WHERE id = $id AND state = 'running' AND locked_by = $worker AND attempt = $attempt
```

A's report says "attempt 1". The row says attempt 2. Nothing is updated, and A logs that it lost the lease. The attempt number is a **fencing token**: it only ever grows, and old holders are refused.

The worker id alone would not be enough. One worker process can hold a stalled thread for attempt 1 and a fresh thread for attempt 2 of the same job, both with the same worker id. Heartbeats are matched on job id and attempt for the same reason.

Fencing protects the job's record. It cannot protect the outside world: if worker A sent an email before it froze, that email has been sent. This is why delivery is at-least-once and tasks must tolerate a second run.

## Failure and retry

When a task raises, the worker records the error and decides what happens next in one statement:

- attempts left: back to `queued`, with `run_at` moved into the future by the backoff delay;
- no attempts left, or the task raised `NonRetryable`: `dead`.

The delay after attempt *n* is `base * factor^(n-1)`, capped, with random jitter of up to 25% either way. Jitter keeps a crowd of jobs that failed together from all retrying at the same instant.

A `dead` job is not deleted. Its full error history stays in the row, and `perdure retry` queues it again with one more attempt.

## The worker

A worker has three kinds of thread.

- The **main loop** counts its free slots, claims that many jobs and hands them to the pool. When there is nothing to claim it sleeps for the poll interval, or until a job finishes.
- The **job threads** run the task function and report the outcome.
- The **housekeeper** sends heartbeats and runs the rescue.

Shutdown is cooperative. `stop()` makes the main loop stop claiming; the worker then waits for the jobs in flight, up to a timeout. Jobs still running after that keep their lease until it expires, and another worker picks them up.

`stop()` is called from signal handlers, which run on the main thread between two instructions of whatever that thread was doing. Taking a lock there can deadlock the process. The wake-up channel between threads is therefore a `SimpleQueue`, whose `put()` is documented as safe in this situation, and not a `threading.Event`.

## One clock

Every comparison of times happens inside PostgreSQL, against `now()`. Workers never compare a lease deadline with their own clock. If they did, a worker whose clock runs five minutes fast would "rescue" every job the moment it was claimed.

## What can go wrong, and what happens

| Failure | Result |
|---|---|
| The worker process is killed mid-job | The lease expires; the job is rescued and runs again as the next attempt. |
| The worker freezes, then resumes | Same. The resumed worker's report is refused by the fence. |
| The task raises an exception | The job is retried after backoff, until `max_attempts`; then it is `dead`. |
| The worker finishes the task but cannot reach the database | The worker waits up to 30 seconds for a connection. If it gets one and the job has not been rescued, the outcome is recorded. Otherwise nothing is recorded and the job runs again. |
| The database is down | Workers log the errors and keep trying. No job is lost, because none is held only in memory. After a long outage a worker can take some tens of seconds to notice that the database is back. |
| Two processes enqueue with the same idempotency key at once | One row is created; both callers get it. |
| A job crashes every worker that runs it | Each crash uses up one attempt; the job ends up `dead`. |
| The process enqueueing a job crashes before commit | The transaction rolls back; the job never existed. |

The test suite covers every row except the two about an unreachable database. The first row is covered by a test that starts a real worker process and kills it. The two database rows were checked by hand, by stopping PostgreSQL under a running worker for 12 and for 42 seconds; automating that is part of the fault-injection milestone.

## Known gaps

- **No hard timeouts.** Tasks run in threads, and a thread cannot be killed. A process pool is planned.
- **Polling.** An idle worker notices new work after at most one poll interval. `LISTEN/NOTIFY` is planned.
- **No retention.** Finished rows are never deleted.
- **Never benchmarked.** The claim query has not been measured against a large table.
- **Transactions at `REPEATABLE READ`.** Enqueueing with an idempotency key on a caller's connection at that isolation level can fail to see a job that a concurrent transaction just created under the same key. perdure raises an error in that case and adds nothing.
- **`SQL_ASCII` databases.** perdure's own connections ask for UTF-8 text. A connection passed in by the caller keeps its own setting, and in a database created with the `SQL_ASCII` encoding it returns bytes, which perdure does not handle.
