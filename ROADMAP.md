# Roadmap

Where perdure is going, in the order it will probably be built. Each milestone lists what "done" means, so progress can be checked and not just claimed.

## Done

### Milestone 1: the job queue core (v0.1)

- [x] Schema with versioned SQL migrations, safe to run from several processes at once
- [x] Enqueue with delays, priorities, named queues and idempotency keys
- [x] Transactional enqueue on a connection the caller owns
- [x] Claiming with `FOR UPDATE SKIP LOCKED`
- [x] Leases, heartbeats and rescue of jobs whose worker went away
- [x] Fencing by attempt number
- [x] Retries with exponential backoff and jitter; `NonRetryable`; a `dead` state
- [x] Threaded worker with graceful shutdown
- [x] Command-line tool: `migrate`, `worker`, `stats`, `jobs`, `retry`, `cancel`
- [x] Tests against a real PostgreSQL, including a worker process killed mid-job

## Next

### Milestone 2: measure it, then make it faster

The queue has never been measured. Do that first, so later changes can be judged by numbers.

- [ ] Benchmark script: jobs enqueued per second, and jobs completed per second with 1, 4 and 16 workers
- [ ] `LISTEN/NOTIFY` wake-ups, so an idle worker starts a new job in milliseconds instead of waiting for the next poll
- [ ] Batch enqueue: many jobs in one statement
- [ ] Check the claim query plan with several queues and a million queued rows; change the index if the plan is poor

Done when: the benchmark results are in the repository, and the time from enqueue to start on an idle worker is under 50 ms.

### Milestone 3: operate it

- [ ] Retention: delete finished jobs older than a configurable age, in small batches
- [ ] Prometheus metrics: queue depth, job duration, failures, rescues
- [ ] `perdure jobs show <id>`: one job in full, with every traceback
- [ ] Cancel a running job cooperatively, through `current_job()`
- [ ] Reconnect cleanly when the database restarts

Done when: a worker left running for a week on a test database needs no manual clean-up.

### Milestone 4: schedules

- [ ] Recurring jobs with cron expressions
- [ ] Exactly one job per tick, however many schedulers are running
- [ ] Catch-up policy for ticks missed while everything was down

Done when: three schedulers running against one database for an hour create exactly one job per tick.

### Milestone 5: limits

- [ ] Concurrency limit per queue, across all workers
- [ ] Rate limit per queue
- [ ] Unique jobs: at most one queued or running job per task and arguments

Done when: a queue limited to two concurrent jobs never runs three, under a test with eight workers.

### Milestone 6: durable workflows

This is the part that turns a job queue into a workflow engine.

- [ ] A workflow is a function made of steps; the result of every finished step is saved
- [ ] After a crash the workflow resumes at the first unfinished step and does not repeat the finished ones
- [ ] Durable sleep: a workflow can wait for days without holding a worker
- [ ] Fan-out and fan-in: start many child jobs and continue when all have finished
- [ ] Compensation steps for undoing work when a later step fails

Done when: a five-step workflow whose worker is killed after every step still finishes, and each step ran exactly once.

### Milestone 7: fault-injection harness

- [ ] Kill workers at random while a known set of jobs runs
- [ ] Cut and delay database connections through a proxy
- [ ] An invariant checker run after every scenario: no job lost, no outcome recorded twice, every dead job explained by its error history

Done when: the harness runs in CI and has found at least one bug that the ordinary tests missed.

### Milestone 8: more kinds of worker

- [ ] `async def` tasks on an event loop
- [ ] A process pool, which makes hard timeouts possible
- [ ] Drain mode for deployments: finish the jobs in flight, take no new ones

### Milestone 9: dashboard

- [ ] A web page with queue depths, recent failures and job details
- [ ] Retry and cancel from the page

## Not planned

- Storage back ends other than PostgreSQL. Transactional enqueue and `SKIP LOCKED` are the point.
- Exactly-once execution of arbitrary side effects. No queue can promise that; perdure will keep saying so.
