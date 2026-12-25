# perdure

Durable background jobs on PostgreSQL.

perdure runs background work (sending an email, resizing an image, calling a slow API) outside the request that asked for it, and makes sure the work still gets done when a worker crashes halfway through. The only infrastructure it needs is the PostgreSQL database you already have.

> **Status: early.** Version 0.1 is the job queue core. It works and is tested against a real PostgreSQL, including a test that kills a worker process in the middle of a job. Workflows, schedules and a dashboard are on the [roadmap](ROADMAP.md). It has not been run in production.

## What works today

- **Jobs survive crashes.** A running job is leased to its worker and kept alive by heartbeats. If the worker dies, the lease runs out and another worker takes the job over.
- **Retries with backoff.** A failed job is tried again after an exponentially growing, jittered wait, up to a maximum number of attempts. After that it is parked as `dead`, where you can inspect it and retry it by hand.
- **No double claims.** Workers take jobs with `FOR UPDATE SKIP LOCKED`, so any number of them can share a queue without getting the same job and without waiting on each other.
- **Fencing.** A worker that stalled and lost its lease cannot overwrite the outcome of the attempt that replaced it.
- **Idempotency keys.** Enqueue with a key, and a second enqueue with the same key adds nothing.
- **Transactional enqueue.** Enqueue inside your own transaction, and the job exists only if your data commits.
- **Delays, priorities and named queues.**
- **A command-line tool** to create the tables, run workers, and inspect, retry or cancel jobs.

## Quick start

You need Python 3.10 or newer and a PostgreSQL database. This starts one in Docker:

```bash
docker run -d --name perdure-pg -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:16
```

Install perdure from source and create its tables:

```bash
git clone https://github.com/Pratikac127/perdure.git
cd perdure
pip install -e .

export PERDURE_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/postgres
perdure migrate
```

On Windows PowerShell, set the variable with `$env:PERDURE_DATABASE_URL = "postgresql://postgres:postgres@localhost:5432/postgres"`.

Define a task in `tasks.py`:

```python
from perdure import Perdure, current_job

app = Perdure()  # reads PERDURE_DATABASE_URL


@app.task(max_attempts=3)
def send_email(to: str, subject: str) -> None:
    print(f"sending {subject!r} to {to} (attempt {current_job().attempt})")
```

Queue some jobs from any Python process:

```python
from tasks import app, send_email

app.enqueue(send_email, {"to": "ada@example.com", "subject": "Welcome"})

# Not before an hour from now.
app.enqueue(send_email, {"to": "ada@example.com", "subject": "Reminder"}, delay=3600)

# However often this line runs, the receipt is sent once.
app.enqueue(
    send_email,
    {"to": "ada@example.com", "subject": "Receipt"},
    idempotency_key="receipt-1001",
)
```

Run a worker, then look at what happened:

```bash
perdure worker --app tasks:app

perdure stats
perdure jobs --state dead
perdure retry 42
```

A fuller example, with a task that fails at random and one that can never succeed, is in [`examples/`](examples).

### Enqueue in your own transaction

Pass your connection, and the job commits or rolls back together with your data:

```python
import psycopg

with psycopg.connect(url) as conn:
    conn.execute("INSERT INTO orders (id, total) VALUES (%s, %s)", (1001, 49))
    app.enqueue(charge_order, {"order_id": 1001}, conn=conn)
# Both are committed here, or neither is.
```

A queue that lives outside the database cannot offer this. There, the process can crash after saving the order and before queueing the job, or the other way round.

## How it works

Every job is one row in the `perdure_jobs` table, and the row moves through these states:

```mermaid
stateDiagram-v2
    [*] --> queued: enqueue
    queued --> running: a worker claims it
    running --> succeeded: the task returned
    running --> queued: the task failed, attempts left
    running --> dead: attempts used up, or NonRetryable
    queued --> cancelled: cancel
    dead --> queued: retry by hand
    cancelled --> queued: retry by hand
    succeeded --> [*]
```

- **Claiming.** A worker claims the next jobs with one `UPDATE ... FOR UPDATE SKIP LOCKED` statement. Rows locked by another worker's claim are skipped, not waited for.
- **Leases and heartbeats.** A claim gives the worker a lease, 30 seconds by default. While the task runs, the worker extends the lease every ten seconds. A worker that dies stops extending it.
- **Rescue.** Every worker regularly looks for running jobs whose lease has expired and puts them back in the queue. The lost attempt counts as a failure, so a job that keeps killing its workers still ends up `dead`.
- **Fencing.** The attempt number is the fencing token. A job can be finished only by the worker that holds the lease for the current attempt. A worker that wakes up after losing its lease reports for an old attempt, and the database refuses the report.
- **One clock.** Every time comes from the database clock. Workers whose own clocks are wrong cannot disagree about when a lease ends.

[`docs/architecture.md`](docs/architecture.md) has the schema, the SQL and the reasoning behind each decision.

## Guarantees and limits

- **A job runs at least once, not exactly once.** If a worker dies after doing the work and before recording it, the work is done again. Write tasks so that a second run does no harm.
- **An outcome is recorded once.** Fencing stops a stale worker from recording a result. It cannot undo side effects that worker already caused.
- **Tasks run in threads.** A thread cannot be killed, so there is no hard timeout yet. A long task can check `current_job().lease_lost` and stop by itself.
- **Workers poll.** An idle worker looks for work once a second by default. Push wake-ups with `LISTEN/NOTIFY` are on the roadmap.
- **Finished jobs are kept.** Nothing deletes old rows yet.

## Command line

```text
perdure migrate                        create or update the tables
perdure worker --app tasks:app         run a worker
        --queues mail,media            queues to serve (default: default)
        --concurrency 8                jobs to run at once (default: 4)
        --lease 60                     lease length in seconds (default: 30)
perdure stats                          count jobs per queue and state
perdure jobs --state dead --limit 50   list the newest jobs
perdure retry 42                       queue a dead or cancelled job again
perdure cancel 42                      cancel a job that has not started
```

Every command takes `--database-url` before the command name, in place of the environment variable.

## Development

```bash
pip install -e ".[dev]"

export PERDURE_TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/postgres
pytest

ruff check . && ruff format --check . && mypy
```

The tests need a real PostgreSQL. They create a throwaway schema, work inside it and drop it at the end, so any database you can create a schema in will do. The suite takes about ten seconds.

perdure is developed and tested on PostgreSQL 16 with Python 3.10 to 3.13.

## Prior art

The ideas here are not new. [Oban](https://github.com/oban-bg/oban) (Elixir), [River](https://github.com/riverqueue/river) (Go), [Graphile Worker](https://github.com/graphile/worker) (Node.js) and [Procrastinate](https://github.com/procrastinate-org/procrastinate) (Python) are mature job queues on PostgreSQL, and [Temporal](https://temporal.io/) and [DBOS](https://www.dbos.dev/) are durable workflow engines. perdure is an independent implementation, written to work through the hard parts of the problem from the first table up. If you need a queue in production today, use one of those.

## License

MIT. See [LICENSE](LICENSE).
