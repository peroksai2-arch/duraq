from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest

from duraq import DEAD, DONE, READY, Queue


@pytest.fixture
def q(tmp_path: Path) -> Queue:
    return Queue(tmp_path / "q.db", lease=5)


def test_put_claim_ack_roundtrip(q: Queue) -> None:
    job_id = q.put("email", {"to": "a@example.com"})
    assert len(q) == 1

    job = q.claim()
    assert job is not None
    assert job.id == job_id
    assert job.kind == "email"
    assert job.payload == {"to": "a@example.com"}
    assert job.attempts == 1
    assert job.state == "claimed"
    assert len(q) == 0
    assert q.claim() is None  # already claimed

    q.ack(job)
    assert q.fetch(job_id).state == DONE  # type: ignore[union-attr]


def test_ordering_priority_then_time(q: Queue) -> None:
    low = q.put("k", "low", priority=0)
    high = q.put("k", "high", priority=10)
    mid = q.put("k", "mid", priority=5)
    assert [q.claim().id for _ in range(3)] == [high, mid, low]  # type: ignore[union-attr]


def test_fifo_within_same_priority(q: Queue) -> None:
    ids = [q.put("k", i) for i in range(5)]
    assert [q.claim().id for _ in range(5)] == ids  # type: ignore[union-attr]


def test_delay_keeps_job_out_of_reach(q: Queue) -> None:
    q.put("k", delay=0.3)
    assert q.claim() is None
    assert q.stats()["due"] == 0
    time.sleep(0.35)
    assert q.claim() is not None


def test_get_blocks_until_available(q: Queue) -> None:
    def producer() -> None:
        time.sleep(0.2)
        q.put("k", "late")

    threading.Thread(target=producer).start()
    started = time.monotonic()
    job = q.get(wait=2, poll=0.05)
    assert job is not None and job.payload == "late"
    assert time.monotonic() - started < 1.5
    assert q.get(wait=0.1, poll=0.05) is None


def test_kind_filter(q: Queue) -> None:
    q.put("a")
    b = q.put("b")
    assert q.claim(["b"]).id == b  # type: ignore[union-attr]
    assert q.claim(["b"]) is None
    assert q.claim([]) is None
    assert q.claim(["a", "c"]) is not None


def test_unique_key_deduplicates_until_settled(q: Queue) -> None:
    first = q.put("email", {"n": 1}, unique_key="user:1")
    again = q.put("email", {"n": 2}, unique_key="user:1")
    assert again == first
    assert len(q) == 1

    job = q.claim()
    assert q.put("email", {"n": 3}, unique_key="user:1") == first  # still claimed
    q.ack(job)  # type: ignore[arg-type]
    fresh = q.put("email", {"n": 4}, unique_key="user:1")
    assert fresh != first


def test_nack_uses_backoff_and_counts_attempts(q: Queue) -> None:
    q.put("k", max_attempts=3)
    job = q.claim()
    assert q.nack(job, error="boom", delay=0) == READY  # type: ignore[arg-type]
    job = q.claim()
    assert job is not None and job.attempts == 2 and job.last_error == "boom"
    assert q.nack(job, delay=0) == READY
    job = q.claim()
    assert job is not None and job.attempts == 3
    assert q.nack(job, error="final") == DEAD
    assert q.claim() is None
    dead = q.list(DEAD)
    assert len(dead) == 1 and dead[0].last_error == "final"


def test_nack_default_delay_is_in_the_future(q: Queue) -> None:
    q.put("k")
    q.nack(q.claim())  # type: ignore[arg-type]
    (job,) = q.list(READY)
    assert job.run_at > time.time() + 1


def test_lease_expiry_returns_job_to_ready(tmp_path: Path) -> None:
    q = Queue(tmp_path / "q.db", lease=0.2)
    q.put("k")
    first = q.claim()
    assert first is not None
    assert q.claim() is None
    time.sleep(0.25)
    second = q.claim()
    assert second is not None and second.id == first.id and second.attempts == 2
    assert second.last_error == "lease expired"
    assert first.lease_token != second.lease_token
    with pytest.raises(LookupError):
        q.ack(first)  # the first holder lost its lease; its token no longer matches
    with pytest.raises(LookupError):
        q.nack(first)
    with pytest.raises(LookupError):
        q.extend(first)
    q.ack(second)  # the current holder is fine
    q.put("k")
    q.ack(q.claim().id)  # a bare id is an administrative override  # type: ignore[union-attr]


def test_extend_keeps_lease_alive(tmp_path: Path) -> None:
    q = Queue(tmp_path / "q.db", lease=0.2)
    q.put("k")
    job = q.claim()
    for _ in range(3):
        time.sleep(0.12)
        q.extend(job)  # type: ignore[arg-type]
    assert q.claim() is None
    q.ack(job)  # type: ignore[arg-type]


def test_retry_dead_and_purge(q: Queue) -> None:
    q.put("k", max_attempts=1)
    q.nack(q.claim())  # type: ignore[arg-type]
    assert q.stats()["states"][DEAD] == 1
    assert q.retry_dead() == 1
    job = q.claim()
    assert job is not None and job.attempts == 1
    q.ack(job)
    assert q.purge(older_than=3600) == 0
    assert q.purge() == 1
    assert q.stats()["states"][DONE] == 0


def test_stats_shape(q: Queue) -> None:
    q.put("a")
    q.put("b", delay=100)
    q.claim()
    s = q.stats()
    assert s["states"] == {"ready": 1, "claimed": 1, "done": 0, "dead": 0}
    assert s["kinds"]["a"]["claimed"] == 1
    assert s["kinds"]["b"]["ready"] == 1
    assert s["due"] == 0
    assert s["expired_leases"] == 0


def test_invalid_max_attempts(q: Queue) -> None:
    with pytest.raises(ValueError):
        q.put("k", max_attempts=0)


def test_concurrent_claims_never_duplicate(tmp_path: Path) -> None:
    path = tmp_path / "q.db"
    q = Queue(path)
    n = 200
    for i in range(n):
        q.put("k", i)

    seen: list[int] = []
    lock = threading.Lock()

    def consume() -> None:
        local = Queue(path)  # separate connection, as a separate worker would have
        while True:
            job = local.claim()
            if job is None:
                return
            with lock:
                seen.append(job.id)
            local.ack(job)

    threads = [threading.Thread(target=consume) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(seen) == list(range(1, n + 1))
    assert q.stats()["states"] == {"ready": 0, "claimed": 0, "done": n, "dead": 0}


def test_memory_queue_for_quick_tests() -> None:
    q = Queue(":memory:")
    q.put("k", 1)
    assert q.claim() is not None
