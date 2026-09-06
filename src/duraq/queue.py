"""The queue itself: one SQLite file, one table, careful transactions."""

from __future__ import annotations

import json
import random
import secrets
import sqlite3
import threading
import time
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

READY = "ready"
CLAIMED = "claimed"
DONE = "done"
DEAD = "dead"
STATES = (READY, CLAIMED, DONE, DEAD)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    kind         TEXT    NOT NULL,
    payload      TEXT    NOT NULL,
    state        TEXT    NOT NULL DEFAULT 'ready',
    priority     INTEGER NOT NULL DEFAULT 0,
    run_at       REAL    NOT NULL,
    attempts     INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    unique_key   TEXT,
    lease_until  REAL,
    lease_token  TEXT,
    last_error   TEXT,
    created_at   REAL    NOT NULL,
    updated_at   REAL    NOT NULL,
    finished_at  REAL
);
CREATE INDEX IF NOT EXISTS jobs_ready_idx
    ON jobs (state, run_at, priority DESC, id) WHERE state = 'ready';
CREATE INDEX IF NOT EXISTS jobs_claimed_idx
    ON jobs (lease_until) WHERE state = 'claimed';
CREATE UNIQUE INDEX IF NOT EXISTS jobs_unique_key_idx
    ON jobs (unique_key) WHERE unique_key IS NOT NULL AND state IN ('ready', 'claimed');
"""


@dataclass(slots=True, frozen=True)
class Job:
    """A claimed or inspected job. ``payload`` is whatever JSON you put in."""

    id: int
    kind: str
    payload: Any
    state: str
    priority: int
    run_at: float
    attempts: int
    max_attempts: int
    unique_key: str | None
    lease_until: float | None
    lease_token: str | None
    last_error: str | None
    created_at: float

    @property
    def attempts_left(self) -> int:
        return max(self.max_attempts - self.attempts, 0)


def default_backoff(attempts: int) -> float:
    """Exponential backoff capped at five minutes, with 20% jitter.

    ``attempts`` is the number of attempts made so far (1 after the first
    failure), so retries wait roughly 2, 4, 8, 16 ... 300 seconds.
    """
    base = min(2.0**attempts, 300.0)
    return base * random.uniform(0.8, 1.2)


class Queue:
    """A durable job queue stored in a single SQLite file.

    Safe to share between threads (each thread gets its own connection) and
    between processes (SQLite handles the locking; WAL mode keeps readers
    and writers from blocking each other).

    Args:
        path: Database file. ``":memory:"`` works for tests but is then
            private to the creating thread.
        lease: Default seconds a claimed job stays reserved before it is
            handed to someone else. Extend long jobs with :meth:`extend`.
        busy_timeout: Seconds to wait on a locked database before giving up.
    """

    def __init__(
        self,
        path: str | Path = "duraq.db",
        *,
        lease: float = 60.0,
        busy_timeout: float = 5.0,
    ) -> None:
        self.path = str(path)
        self.lease = lease
        self.busy_timeout = busy_timeout
        self._local = threading.local()
        self._memory_conn: sqlite3.Connection | None = None
        with self._conn() as conn:
            conn.executescript(_SCHEMA)

    # -- connections -------------------------------------------------------

    def _conn(self) -> sqlite3.Connection:
        if self.path == ":memory:":
            if self._memory_conn is None:
                self._memory_conn = self._open()
            return self._memory_conn
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._local.conn = self._open()
        return conn

    def _open(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path,
            timeout=self.busy_timeout,
            isolation_level=None,  # autocommit; explicit BEGIN where it matters
            check_same_thread=self.path != ":memory:",
        )
        conn.row_factory = sqlite3.Row
        if self.path != ":memory:":
            conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def close(self) -> None:
        """Close this thread's connection. Other threads are unaffected."""
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None
        if self._memory_conn is not None:
            self._memory_conn.close()
            self._memory_conn = None

    # -- producing ---------------------------------------------------------

    def put(
        self,
        kind: str,
        payload: Any = None,
        *,
        delay: float = 0.0,
        priority: int = 0,
        max_attempts: int = 3,
        unique_key: str | None = None,
    ) -> int:
        """Enqueue a job and return its id.

        ``unique_key`` deduplicates: while a job with the same key is ready
        or claimed, another ``put`` returns the existing id instead of
        inserting. Once that job is done or dead the key is free again.
        """
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        now = time.time()
        conn = self._conn()
        try:
            cur = conn.execute(
                "INSERT INTO jobs (kind, payload, priority, run_at, max_attempts, unique_key,"
                " created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    kind,
                    json.dumps(payload),
                    priority,
                    now + delay,
                    max_attempts,
                    unique_key,
                    now,
                    now,
                ),
            )
        except sqlite3.IntegrityError:
            row = conn.execute(
                "SELECT id FROM jobs WHERE unique_key = ? AND state IN ('ready', 'claimed')",
                (unique_key,),
            ).fetchone()
            if row is None:  # pragma: no cover - lost a race with ack; retry once
                return self.put(
                    kind,
                    payload,
                    delay=delay,
                    priority=priority,
                    max_attempts=max_attempts,
                    unique_key=unique_key,
                )
            return int(row["id"])
        return int(cur.lastrowid or 0)

    # -- consuming ---------------------------------------------------------

    def claim(
        self, kinds: Iterable[str] | None = None, *, lease: float | None = None
    ) -> Job | None:
        """Reserve the next ready job, or return ``None`` when nothing is due.

        Order: highest ``priority`` first, then earliest ``run_at``, then id.
        The job is leased for ``lease`` seconds; if it is neither acked nor
        nacked by then it becomes ready again for another worker.
        """
        lease = self.lease if lease is None else lease
        kind_list = list(kinds) if kinds is not None else None
        if kind_list is not None and not kind_list:
            return None
        now = time.time()
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            self._reclaim_expired(conn, now)
            where = "state = 'ready' AND run_at <= ?"
            params: list[Any] = [now]
            if kind_list is not None:
                where += f" AND kind IN ({','.join('?' * len(kind_list))})"
                params.extend(kind_list)
            row = conn.execute(
                f"SELECT id FROM jobs WHERE {where} ORDER BY priority DESC, run_at, id LIMIT 1",
                params,
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None
            token = secrets.token_hex(8)
            conn.execute(
                "UPDATE jobs SET state = 'claimed', lease_until = ?, lease_token = ?,"
                " attempts = attempts + 1, updated_at = ? WHERE id = ?",
                (now + lease, token, now, row["id"]),
            )
            job = self._row_to_job(
                conn.execute("SELECT * FROM jobs WHERE id = ?", (row["id"],)).fetchone()
            )
            conn.execute("COMMIT")
            return job
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def get(
        self,
        kinds: Iterable[str] | None = None,
        *,
        wait: float | None = None,
        poll: float = 0.25,
        lease: float | None = None,
    ) -> Job | None:
        """Like :meth:`claim` but blocks up to ``wait`` seconds for a job.

        ``wait=None`` blocks until a job arrives.
        """
        kind_list = list(kinds) if kinds is not None else None
        deadline = None if wait is None else time.monotonic() + wait
        while True:
            job = self.claim(kind_list, lease=lease)
            if job is not None:
                return job
            if deadline is not None and time.monotonic() >= deadline:
                return None
            time.sleep(poll)

    @staticmethod
    def _ident(job: Job | int) -> tuple[int, str | None]:
        """Return ``(id, lease_token)``.

        Passing a :class:`Job` enforces that the caller still holds the lease:
        if the lease lapsed and another worker re-claimed the job, the token
        no longer matches and the call raises ``LookupError`` instead of
        settling someone else's work. Passing a bare id skips that check and
        is meant for administrative use.
        """
        if isinstance(job, int):
            return job, None
        return job.id, job.lease_token

    def ack(self, job: Job | int) -> None:
        """Mark a claimed job done. Raises ``LookupError`` if the lease was lost."""
        job_id, token = self._ident(job)
        now = time.time()
        cur = self._conn().execute(
            "UPDATE jobs SET state = 'done', lease_until = NULL, lease_token = NULL,"
            " updated_at = ?, finished_at = ?"
            " WHERE id = ? AND state = 'claimed' AND (? IS NULL OR lease_token = ?)",
            (now, now, job_id, token, token),
        )
        if cur.rowcount == 0:
            raise LookupError(f"job {job_id} is not claimed by you (lease lost or settled)")

    def nack(self, job: Job | int, *, error: str | None = None, delay: float | None = None) -> str:
        """Release a claimed job after a failure.

        If attempts remain the job goes back to ready after ``delay`` seconds
        (default: exponential backoff). Otherwise it is moved to ``dead``.
        Returns the new state.
        """
        job_id, token = self._ident(job)
        now = time.time()
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT attempts, max_attempts FROM jobs WHERE id = ? AND state = 'claimed'"
                " AND (? IS NULL OR lease_token = ?)",
                (job_id, token, token),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise LookupError(f"job {job_id} is not claimed by you (lease lost or settled)")
            if row["attempts"] >= row["max_attempts"]:
                conn.execute(
                    "UPDATE jobs SET state = 'dead', lease_until = NULL, lease_token = NULL,"
                    " last_error = ?, updated_at = ?, finished_at = ? WHERE id = ?",
                    (error, now, now, job_id),
                )
                state = DEAD
            else:
                wait = default_backoff(row["attempts"]) if delay is None else delay
                conn.execute(
                    "UPDATE jobs SET state = 'ready', lease_until = NULL, lease_token = NULL,"
                    " run_at = ?, last_error = ?, updated_at = ? WHERE id = ?",
                    (now + wait, error, now, job_id),
                )
                state = READY
            conn.execute("COMMIT")
            return state
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    def extend(self, job: Job | int, lease: float | None = None) -> None:
        """Push a claimed job's lease further into the future (heartbeat)."""
        job_id, token = self._ident(job)
        lease = self.lease if lease is None else lease
        now = time.time()
        cur = self._conn().execute(
            "UPDATE jobs SET lease_until = ?, updated_at = ? WHERE id = ? AND state = 'claimed'"
            " AND (? IS NULL OR lease_token = ?)",
            (now + lease, now, job_id, token, token),
        )
        if cur.rowcount == 0:
            raise LookupError(f"job {job_id} is not claimed by you (lease lost or settled)")

    # -- inspection and maintenance ---------------------------------------

    def fetch(self, job_id: int) -> Job | None:
        row = self._conn().execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return self._row_to_job(row) if row else None

    def list(
        self, state: str | None = None, *, kind: str | None = None, limit: int = 100
    ) -> list[Job]:
        where, params = [], []
        if state is not None:
            where.append("state = ?")
            params.append(state)
        if kind is not None:
            where.append("kind = ?")
            params.append(kind)
        sql = "SELECT * FROM jobs"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY id LIMIT ?"
        params.append(limit)
        return [self._row_to_job(r) for r in self._conn().execute(sql, params)]

    def stats(self) -> dict[str, Any]:
        """Counts per state and per kind, plus how many ready jobs are due now."""
        conn = self._conn()
        now = time.time()
        by_state = {s: 0 for s in STATES}
        for row in conn.execute("SELECT state, COUNT(*) AS n FROM jobs GROUP BY state"):
            by_state[row["state"]] = row["n"]
        by_kind: dict[str, dict[str, int]] = {}
        for row in conn.execute("SELECT kind, state, COUNT(*) AS n FROM jobs GROUP BY kind, state"):
            by_kind.setdefault(row["kind"], {s: 0 for s in STATES})[row["state"]] = row["n"]
        due = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE state = 'ready' AND run_at <= ?", (now,)
        ).fetchone()[0]
        expired = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE state = 'claimed' AND lease_until < ?", (now,)
        ).fetchone()[0]
        return {"states": by_state, "kinds": by_kind, "due": due, "expired_leases": expired}

    def retry_dead(self, kind: str | None = None) -> int:
        """Move dead jobs back to ready with a fresh attempt budget. Returns the count."""
        now = time.time()
        sql = (
            "UPDATE jobs SET state = 'ready', attempts = 0, run_at = ?, updated_at = ?,"
            " finished_at = NULL WHERE state = 'dead'"
        )
        params: list[Any] = [now, now]
        if kind is not None:
            sql += " AND kind = ?"
            params.append(kind)
        return self._conn().execute(sql, params).rowcount

    def purge(self, *, older_than: float = 0.0, states: Iterable[str] = (DONE, DEAD)) -> int:
        """Delete finished jobs older than ``older_than`` seconds. Returns the count."""
        state_list = list(states)
        if not state_list:
            return 0
        cutoff = time.time() - older_than
        sql = (
            f"DELETE FROM jobs WHERE state IN ({','.join('?' * len(state_list))})"
            " AND COALESCE(finished_at, updated_at) <= ?"
        )
        return self._conn().execute(sql, [*state_list, cutoff]).rowcount

    def reclaim_expired(self) -> int:
        """Return jobs with lapsed leases to ready. Called automatically by claim."""
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            n = self._reclaim_expired(conn, time.time())
            conn.execute("COMMIT")
            return n
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def __len__(self) -> int:
        return int(
            self._conn().execute("SELECT COUNT(*) FROM jobs WHERE state = 'ready'").fetchone()[0]
        )

    # -- internals ---------------------------------------------------------

    @staticmethod
    def _reclaim_expired(conn: sqlite3.Connection, now: float) -> int:
        return conn.execute(
            "UPDATE jobs SET state = 'ready', lease_until = NULL, lease_token = NULL,"
            " updated_at = ?, last_error = COALESCE(last_error, 'lease expired')"
            " WHERE state = 'claimed' AND lease_until < ?",
            (now, now),
        ).rowcount

    @staticmethod
    def _row_to_job(row: sqlite3.Row) -> Job:
        return Job(
            id=row["id"],
            kind=row["kind"],
            payload=json.loads(row["payload"]),
            state=row["state"],
            priority=row["priority"],
            run_at=row["run_at"],
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            unique_key=row["unique_key"],
            lease_until=row["lease_until"],
            lease_token=row["lease_token"],
            last_error=row["last_error"],
            created_at=row["created_at"],
        )
