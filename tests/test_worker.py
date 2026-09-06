from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest

from duraq import DEAD, DONE, READY, Drop, Job, Queue, Retry, Worker


@pytest.fixture
def q(tmp_path: Path) -> Queue:
    return Queue(tmp_path / "q.db", lease=5)


def test_handler_success_acks(q: Queue) -> None:
    w = Worker(q)
    seen: list[Job] = []
    w.task("greet")(seen.append)
    q.put("greet", "hi")
    assert w.run_once() is True
    assert w.run_once() is False
    assert seen[0].payload == "hi"
    assert q.fetch(seen[0].id).state == DONE  # type: ignore[union-attr]


def test_exception_nacks_with_traceback(q: Queue) -> None:
    w = Worker(q)

    @w.task("bad")
    def bad(_: Job) -> None:
        raise ValueError("nope")

    q.put("bad", max_attempts=2)
    w.run_once()
    (job,) = q.list(READY)
    assert job.attempts == 1 and "ValueError: nope" in (job.last_error or "")


def test_retry_and_drop_exceptions(q: Queue) -> None:
    w = Worker(q)

    @w.task("retry")
    def retry(_: Job) -> None:
        raise Retry(delay=60, reason="not yet")

    @w.task("drop")
    def drop(_: Job) -> None:
        raise Drop("garbage")

    q.put("retry", max_attempts=5)
    assert w.run_once()
    (retried,) = q.list(kind="retry")
    assert retried.state == READY and retried.last_error == "not yet"

    q.put("drop", max_attempts=5)
    assert w.run_once()
    (dropped,) = q.list(kind="drop")
    assert dropped.state == DEAD and dropped.last_error == "garbage"


def test_worker_only_claims_registered_kinds(q: Queue) -> None:
    w = Worker(q)
    w.task("known")(lambda _: None)
    q.put("unknown")
    assert w.run_once() is False
    assert len(q) == 1


def test_run_with_concurrency_processes_everything(q: Queue) -> None:
    w = Worker(q, concurrency=4, poll=0.05)
    counter = {"n": 0}
    lock = threading.Lock()

    @w.task("work")
    def work(_: Job) -> None:
        time.sleep(0.02)
        with lock:
            counter["n"] += 1

    for _ in range(20):
        q.put("work")
    processed = w.run(max_jobs=20, install_signals=False)
    assert processed == 20
    assert counter["n"] == 20
    assert q.stats()["states"] == {"ready": 0, "claimed": 0, "done": 20, "dead": 0}


def test_stop_from_another_thread(q: Queue) -> None:
    w = Worker(q, poll=0.05)
    w.task("k")(lambda _: None)
    threading.Timer(0.2, w.stop).start()
    started = time.monotonic()
    assert w.run(install_signals=False) == 0
    assert time.monotonic() - started < 2


def test_heartbeat_extends_lease_for_slow_handler(tmp_path: Path) -> None:
    q = Queue(tmp_path / "q.db", lease=0.3)
    w = Worker(q, concurrency=1, heartbeat=0.1, lease=0.3)

    @w.task("slow")
    def slow(_: Job) -> None:
        time.sleep(0.7)  # longer than the lease; only survives thanks to heartbeat

    q.put("slow")
    w.run(max_jobs=1, install_signals=False)
    (job,) = q.list()
    assert job.state == DONE and job.attempts == 1


def test_duplicate_registration_rejected(q: Queue) -> None:
    w = Worker(q)
    w.task("k")(lambda _: None)
    with pytest.raises(ValueError):
        w.task("k")(lambda _: None)


def test_run_without_handlers_is_an_error(q: Queue) -> None:
    with pytest.raises(RuntimeError):
        Worker(q).run()
