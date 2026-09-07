# duraq

[![CI](https://github.com/peroksai2-arch/duraq/actions/workflows/ci.yml/badge.svg)](https://github.com/peroksai2-arch/duraq/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-blue)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A durable job queue in one SQLite file. Leases, retries with exponential
backoff, dead-letter, priorities, delayed jobs, deduplication, a thread-pool
worker and a CLI. No Redis, no broker, no dependencies beyond the standard
library.

```python
from duraq import Queue, Worker

q = Queue("jobs.db")
q.put("send_email", {"to": "ada@example.com"}, priority=5, max_attempts=5)
q.put("nightly_report", delay=3600, unique_key="report:2026-09-07")

worker = Worker(q, concurrency=4)


@worker.task("send_email")
def send_email(job):
    smtp.send(job.payload["to"])  # raise to retry, return to ack


worker.run()  # Ctrl-C finishes in-flight jobs, then exits
```

## When to use it

You have a small service, a CLI tool or a side project and need "run this
later, retry if it fails, do not lose it if the process dies". Standing up
Redis or RabbitMQ for that is more infrastructure than the problem deserves.
SQLite is already on the machine, survives restarts, and handles far more
throughput than most apps will ever push through a queue.

Reach for Celery, RQ or a hosted queue when you need many machines consuming
the same queue, or hundreds of jobs per second sustained.

## Guarantees

- **At-least-once delivery.** A job is `ready`, then `claimed` by exactly one
  consumer for the length of its lease, then `done` or `dead`. If the consumer
  dies mid-job the lease lapses and another consumer picks it up. Make handlers
  idempotent.
- **Crash-safe.** Every state change is one SQLite transaction in WAL mode.
  Pull the plug; on restart the queue is exactly as it was.
- **No duplicate claims.** Claiming happens inside `BEGIN IMMEDIATE`, so two
  workers on the same file never get the same job. The test-suite hammers this
  with eight threads on one database.
- **Ordering.** Highest `priority` first, then earliest `run_at`, then insertion
  order.

## Producing

```python
q.put(kind, payload=None, *, delay=0, priority=0, max_attempts=3, unique_key=None) -> int
```

`payload` is anything `json.dumps` accepts. `unique_key` deduplicates: while a
job with the same key is ready or claimed, `put` returns the existing id
instead of inserting. Once that job finishes the key is free again, which is
exactly what you want for "sync user 42" style jobs.

## Consuming by hand

```python
job = q.claim(lease=30)  # None when nothing is due
job = q.get(wait=10)  # blocking variant
try:
    handle(job.payload)
    q.ack(job)
except Exception as e:
    q.nack(job, error=str(e))  # back to ready after backoff, or dead after max_attempts
```

`nack(job, delay=...)` overrides the backoff. `q.extend(job)` pushes the lease
out for long jobs. `ack`, `nack` and `extend` raise `LookupError` if the lease
already expired and someone else owns the job now.

Default backoff: `min(2 ** attempts, 300)` seconds with 20% jitter.

## The worker

```python
worker = Worker(q, concurrency=4, poll=0.5, lease=60, heartbeat=15)
```

- Handlers are registered per `kind` with `@worker.task("kind")`. The worker
  only claims kinds it can handle, so several worker processes with different
  handler sets can share one file.
- Return normally to ack. Raise anything to nack with the traceback stored in
  `last_error`.
- Raise `duraq.Retry(delay=5)` to retry with a specific delay, or
  `duraq.Drop("reason")` to send the job to dead immediately.
- `heartbeat=15` extends leases of running jobs every 15 s so a slow handler
  never loses its job to another worker.
- `SIGINT`/`SIGTERM` stop claiming, let in-flight handlers finish, then return.
- `worker.run_once()` runs a single job synchronously, handy in tests.

## CLI

```bash
duraq jobs.db stats                          # counts per state and kind, JSON
duraq jobs.db list --state dead              # who failed and why
duraq jobs.db peek 42                        # inspect one job as JSON
duraq jobs.db put send_email '{"to":"x"}' --delay 10m --priority 5
duraq jobs.db retry-dead --kind send_email   # give them another go
duraq jobs.db purge --older-than 7d          # delete finished jobs
duraq jobs.db work -m myapp.tasks -c 8       # run handlers from a module
```

`work` imports the module and uses its `worker` (a `duraq.Worker`) or calls
its `register(worker)` function. See [`examples/handlers.py`](examples/handlers.py).

## Schema

One table. Inspect it with any SQLite client while the queue is live.

| column         | meaning                                                   |
|----------------|-----------------------------------------------------------|
| `state`        | `ready`, `claimed`, `done`, `dead`                        |
| `run_at`       | earliest time the job may be claimed                      |
| `lease_until`  | when a claimed job becomes ready again if not acked       |
| `attempts`     | incremented on every claim                                |
| `max_attempts` | after this many failed attempts the job is dead           |
| `unique_key`   | partial unique index over ready and claimed jobs          |
| `last_error`   | message or traceback from the last failure                |

## Performance

Measured on a laptop NVMe SSD, Python 3.11, WAL mode, `synchronous=NORMAL`:

| operation                          | rate           |
|------------------------------------|----------------|
| `put`, single producer             | ~25,000 jobs/s |
| `claim` + `ack`, one consumer      | ~3,500 jobs/s  |
| `claim` + `ack`, eight consumers   | ~2,700 jobs/s  |

Claiming is a write transaction, and SQLite serialises writers, so adding
consumers does not add throughput; it adds a little lock contention. That is
fine for the intended use, where handlers take far longer than the queue
bookkeeping does.

## Development

```bash
pip install -e ".[dev]"
ruff check . && pytest
```

CI runs the suite on Linux, macOS and Windows.

## License

MIT
