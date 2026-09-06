"""Run registered handlers against a queue with a thread pool."""

from __future__ import annotations

import contextlib
import logging
import signal
import threading
import time
import traceback
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .queue import Job, Queue

log = logging.getLogger("duraq")

Handler = Callable[[Job], Any]


class Retry(Exception):
    """Raise from a handler to retry after ``delay`` seconds (default backoff)."""

    def __init__(self, delay: float | None = None, reason: str | None = None) -> None:
        super().__init__(reason or "retry requested")
        self.delay = delay
        self.reason = reason


class Drop(Exception):
    """Raise from a handler to give up on the job immediately (moves it to dead)."""

    def __init__(self, reason: str | None = None) -> None:
        super().__init__(reason or "dropped by handler")
        self.reason = reason


class Worker:
    """Claims jobs whose ``kind`` has a registered handler and runs them.

    Args:
        queue: The queue to consume.
        concurrency: Max handlers running at once.
        poll: Seconds to sleep when nothing is due.
        lease: Lease per claimed job. Pick something longer than your slowest
            handler, or call ``queue.extend(job)`` from inside long handlers.
        heartbeat: If set, the worker extends the lease of running jobs every
            this many seconds so a slow handler never loses its job.
    """

    def __init__(
        self,
        queue: Queue,
        *,
        concurrency: int = 4,
        poll: float = 0.5,
        lease: float | None = None,
        heartbeat: float | None = None,
    ) -> None:
        self.queue = queue
        self.concurrency = max(1, concurrency)
        self.poll = poll
        self.lease = lease
        self.heartbeat = heartbeat
        self.handlers: dict[str, Handler] = {}
        self._stop = threading.Event()
        self._running: dict[int, Job] = {}
        self._running_lock = threading.Lock()

    # -- registration ------------------------------------------------------

    def task(self, kind: str) -> Callable[[Handler], Handler]:
        """Decorator: ``@worker.task("send_email")``."""

        def register(fn: Handler) -> Handler:
            self.register(kind, fn)
            return fn

        return register

    def register(self, kind: str, fn: Handler) -> None:
        if kind in self.handlers:
            raise ValueError(f"handler for {kind!r} already registered")
        self.handlers[kind] = fn

    # -- execution ---------------------------------------------------------

    def run_once(self) -> bool:
        """Claim and run one job synchronously. Returns False if none was due."""
        job = self.queue.claim(self.handlers, lease=self.lease)
        if job is None:
            return False
        self._execute(job)
        return True

    def run(self, *, max_jobs: int | None = None, install_signals: bool = True) -> int:
        """Consume until :meth:`stop` is called, SIGINT/SIGTERM arrives, or
        ``max_jobs`` have been processed. Returns the number processed."""
        if not self.handlers:
            raise RuntimeError("no handlers registered")
        if install_signals and threading.current_thread() is threading.main_thread():
            self._install_signals()
        processed = 0
        pool = ThreadPoolExecutor(max_workers=self.concurrency, thread_name_prefix="duraq")
        heartbeat_thread = None
        if self.heartbeat:
            heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
            heartbeat_thread.start()
        inflight: set[Any] = set()
        try:
            while not self._stop.is_set():
                inflight = {f for f in inflight if not f.done()}
                if len(inflight) >= self.concurrency:
                    time.sleep(0.05)
                    continue
                if max_jobs is not None and processed >= max_jobs:
                    break
                job = self.queue.claim(self.handlers, lease=self.lease)
                if job is None:
                    self._stop.wait(self.poll)
                    continue
                processed += 1
                inflight.add(pool.submit(self._execute, job))
        finally:
            pool.shutdown(wait=True)
        return processed

    def stop(self) -> None:
        self._stop.set()

    def _install_signals(self) -> None:
        def handler(signum: int, _frame: Any) -> None:
            log.info("signal %s received, finishing in-flight jobs", signum)
            self.stop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            # Fails off the main thread or on exotic platforms; the worker still runs.
            with contextlib.suppress(ValueError, OSError):
                signal.signal(sig, handler)

    def _heartbeat_loop(self) -> None:
        assert self.heartbeat
        while not self._stop.wait(self.heartbeat):
            with self._running_lock:
                jobs = list(self._running.values())
            for job in jobs:
                with contextlib.suppress(LookupError):  # finished between snapshot and extend
                    self.queue.extend(job, self.lease)

    def _execute(self, job: Job) -> None:
        handler = self.handlers[job.kind]
        with self._running_lock:
            self._running[job.id] = job
        try:
            handler(job)
        except Retry as exc:
            state = self.queue.nack(job, error=exc.reason or "retry", delay=exc.delay)
            log.info("job %s (%s) retry requested -> %s", job.id, job.kind, state)
        except Drop as exc:
            self._kill(job, exc.reason or "dropped")
            log.warning("job %s (%s) dropped: %s", job.id, job.kind, exc.reason)
        except Exception:
            error = traceback.format_exc(limit=8)
            state = self.queue.nack(job, error=error)
            log.exception(
                "job %s (%s) failed on attempt %s/%s -> %s",
                job.id,
                job.kind,
                job.attempts,
                job.max_attempts,
                state,
            )
        else:
            try:
                self.queue.ack(job)
            except LookupError:
                log.warning("job %s (%s) finished after its lease expired", job.id, job.kind)
        finally:
            with self._running_lock:
                self._running.pop(job.id, None)

    def _kill(self, job: Job, reason: str) -> None:
        """Send a job straight to dead regardless of remaining attempts."""
        now = time.time()
        self.queue._conn().execute(  # noqa: SLF001 - intentional low-level access
            "UPDATE jobs SET state = 'dead', lease_until = NULL, lease_token = NULL,"
            " last_error = ?, updated_at = ?, finished_at = ?"
            " WHERE id = ? AND state = 'claimed' AND lease_token = ?",
            (reason, now, now, job.id, job.lease_token),
        )
