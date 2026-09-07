from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from duraq import Queue
from duraq.cli import _duration, main, peek


def test_duration_parsing() -> None:
    assert _duration("30") == 30
    assert _duration("30s") == 30
    assert _duration("10m") == 600
    assert _duration("2h") == 7200
    assert _duration("7d") == 604800


def test_put_stats_list_retry_purge(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db = str(tmp_path / "q.db")
    assert main([db, "put", "email", '{"to": "x"}', "--priority", "3", "--max-attempts", "1"]) == 0
    job_id = int(capsys.readouterr().out.strip())

    assert main([db, "stats"]) == 0
    stats = json.loads(capsys.readouterr().out)
    assert stats["states"]["ready"] == 1 and stats["kinds"]["email"]["ready"] == 1

    q = Queue(db)
    q.nack(q.claim(), error="failed")  # type: ignore[arg-type]
    assert main([db, "list", "--state", "dead"]) == 0
    out = capsys.readouterr().out
    assert f"#{job_id}" in out and "email" in out and "failed" in out

    assert main([db, "retry-dead"]) == 0
    assert capsys.readouterr().out.strip() == "1"
    q.ack(q.claim())  # type: ignore[arg-type]
    assert main([db, "purge", "--older-than", "0"]) == 0
    assert capsys.readouterr().out.strip() == "1"


def test_put_rejects_bad_json(tmp_path: Path) -> None:
    assert main([str(tmp_path / "q.db"), "put", "k", "{not json"]) == 2


def test_work_command_loads_module(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "handlers.py").write_text(
        "import duraq\n"
        "worker = duraq.Worker(duraq.Queue(':memory:'))\n"
        "@worker.task('hello')\n"
        "def hello(job):\n"
        "    print('hello', job.payload)\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    sys.modules.pop("handlers", None)
    db = str(tmp_path / "q.db")
    Queue(db).put("hello", "world")
    assert main([db, "work", "-m", "handlers", "--max-jobs", "1", "--poll", "0.01"]) == 0
    captured = capsys.readouterr()
    assert "hello world" in captured.out
    assert "processed 1 jobs" in captured.err


def test_work_command_requires_worker_or_register(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "empty_mod.py").write_text("x = 1\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    assert main([str(tmp_path / "q.db"), "work", "-m", "empty_mod"]) == 2


def test_peek(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db = str(tmp_path / "q.db")
    q = Queue(db)
    job_id = q.put("send_email", {"to": "alice@example.com", "body": "hello"}, priority=5)

    assert main([db, "peek", str(job_id)]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["id"] == job_id
    assert data["kind"] == "send_email"
    assert data["payload"] == {"to": "alice@example.com", "body": "hello"}
    assert data["state"] == "ready"
    assert data["priority"] == 5
    assert data["attempts"] == 0
    assert data["last_error"] is None

    # After a failure, last_error and attempts are shown
    job = q.claim()
    assert job is not None
    q.nack(job, error="smtp connection failed")
    assert peek(q, job_id) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["last_error"] == "smtp connection failed"
    assert data["attempts"] == 1

    # Non-existent job returns 1 and logs to stderr
    assert main([db, "peek", "9999"]) == 1
    err = capsys.readouterr().err
    assert "job 9999 not found" in err

