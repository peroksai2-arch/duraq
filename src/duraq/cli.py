"""``duraq`` command line: stats, listing, retrying, purging and running workers."""

from __future__ import annotations

import argparse
import dataclasses
import importlib
import json
import logging
import sys
import time
from collections.abc import Sequence

from .queue import STATES, Queue
from .worker import Worker


def _duration(text: str) -> float:
    """Parse ``30``, ``30s``, ``10m``, ``2h``, ``7d`` into seconds."""
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    if text and text[-1] in units:
        return float(text[:-1]) * units[text[-1]]
    return float(text)


def peek(q: Queue, job_id: int) -> int:
    """Fetch a single job by id and print it as JSON."""
    job = q.fetch(job_id)
    if job is None:
        print(f"job {job_id} not found", file=sys.stderr)
        return 1
    print(json.dumps(dataclasses.asdict(job), indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="duraq", description="SQLite-backed durable job queue")
    p.add_argument("db", help="path to the queue database")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("stats", help="counts per state and kind")

    ls = sub.add_parser("list", help="show jobs")
    ls.add_argument("--state", choices=STATES)
    ls.add_argument("--kind")
    ls.add_argument("--limit", type=int, default=50)

    pk = sub.add_parser("peek", help="print one job as JSON")
    pk.add_argument("id", type=int, help="job id")

    put = sub.add_parser("put", help="enqueue a job")
    put.add_argument("kind")
    put.add_argument("payload", nargs="?", default="null", help="JSON payload")
    put.add_argument("--delay", type=_duration, default=0.0)
    put.add_argument("--priority", type=int, default=0)
    put.add_argument("--max-attempts", type=int, default=3)
    put.add_argument("--unique-key")

    rd = sub.add_parser("retry-dead", help="move dead jobs back to ready")
    rd.add_argument("--kind")

    pg = sub.add_parser("purge", help="delete finished jobs")
    pg.add_argument("--older-than", type=_duration, default="0", help="e.g. 7d, 12h, 30m")

    wk = sub.add_parser("work", help="run handlers from a module")
    wk.add_argument(
        "-m",
        "--module",
        required=True,
        help="module exposing a `worker` (duraq.Worker) or `register(worker)` function",
    )
    wk.add_argument("-c", "--concurrency", type=int, default=4)
    wk.add_argument("--poll", type=float, default=0.5)
    wk.add_argument("--lease", type=float)
    wk.add_argument("--heartbeat", type=float)
    wk.add_argument("--max-jobs", type=int)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    q = Queue(args.db)

    if args.command == "stats":
        print(json.dumps(q.stats(), indent=2))
    elif args.command == "list":
        now = time.time()
        for job in q.list(args.state, kind=args.kind, limit=args.limit):
            due = "" if job.state != "ready" else f" due in {max(job.run_at - now, 0):.0f}s"
            err = f"  ! {job.last_error.strip().splitlines()[-1]}" if job.last_error else ""
            print(
                f"#{job.id:<6} {job.state:<8} {job.kind:<20} p{job.priority} "
                f"{job.attempts}/{job.max_attempts}{due}{err}"
            )
    elif args.command == "peek":
        return peek(q, args.id)
    elif args.command == "put":
        try:
            payload = json.loads(args.payload)
        except ValueError as exc:
            print(f"payload is not valid JSON: {exc}", file=sys.stderr)
            return 2
        job_id = q.put(
            args.kind,
            payload,
            delay=args.delay,
            priority=args.priority,
            max_attempts=args.max_attempts,
            unique_key=args.unique_key,
        )
        print(job_id)
    elif args.command == "retry-dead":
        print(q.retry_dead(args.kind))
    elif args.command == "purge":
        print(q.purge(older_than=args.older_than))
    elif args.command == "work":
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
        if "" not in sys.path:
            sys.path.insert(0, "")
        module = importlib.import_module(args.module)
        worker = getattr(module, "worker", None)
        if isinstance(worker, Worker):
            worker.queue = q
            worker.concurrency = args.concurrency
            worker.poll = args.poll
            if args.lease is not None:
                worker.lease = args.lease
            if args.heartbeat is not None:
                worker.heartbeat = args.heartbeat
        else:
            worker = Worker(
                q,
                concurrency=args.concurrency,
                poll=args.poll,
                lease=args.lease,
                heartbeat=args.heartbeat,
            )
            register = getattr(module, "register", None)
            if register is None:
                print(
                    f"{args.module} must define `worker = duraq.Worker(...)` or `register(worker)`",
                    file=sys.stderr,
                )
                return 2
            register(worker)
        n = worker.run(max_jobs=args.max_jobs)
        print(f"processed {n} jobs", file=sys.stderr)
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
