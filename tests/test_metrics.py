from copy import deepcopy

from duraq import Queue
from duraq.metrics import format_prometheus_stats


def test_snapshot_metrics_are_grouped_sorted_and_pure():
    stats = {
        "states": {"ready": 3, "done": 1},
        "kinds": {"report": {"ready": 3, "done": 0}, "email": {"ready": 0, "done": 1}},
        "due": 2,
        "expired_leases": 1,
    }
    original = deepcopy(stats)

    assert format_prometheus_stats(stats) == (
        "# HELP duraq_jobs Jobs by state and kind.\n"
        "# TYPE duraq_jobs gauge\n"
        'duraq_jobs{state="done",kind="email"} 1\n'
        'duraq_jobs{state="ready",kind="email"} 0\n'
        'duraq_jobs{state="done",kind="report"} 0\n'
        'duraq_jobs{state="ready",kind="report"} 3\n'
        "# HELP duraq_jobs_by_state Jobs by state across all kinds.\n"
        "# TYPE duraq_jobs_by_state gauge\n"
        'duraq_jobs_by_state{state="done"} 1\n'
        'duraq_jobs_by_state{state="ready"} 3\n'
        "# HELP duraq_due_jobs Ready jobs due now.\n"
        "# TYPE duraq_due_jobs gauge\n"
        "duraq_due_jobs 2\n"
        "# HELP duraq_expired_leases Claimed jobs with expired leases.\n"
        "# TYPE duraq_expired_leases gauge\n"
        "duraq_expired_leases 1\n"
    )
    assert stats == original


def test_kind_label_preserves_unicode_and_escapes_special_characters():
    kind = 'batch\\west"zone\nréessai'
    stats = {
        "states": {"ready": 3},
        "kinds": {kind: {"ready": 3}},
        "due": 3,
        "expired_leases": 0,
    }
    sample = r'duraq_jobs{state="ready",kind="batch\\west\"zone\nréessai"} 3'
    assert sample in format_prometheus_stats(stats).splitlines()


def test_queue_snapshot_renders_empty_and_populated_states(tmp_path):
    queue = Queue(tmp_path / "jobs.db")
    try:
        empty = format_prometheus_stats(queue.stats())
        assert "duraq_jobs{" not in empty
        assert 'duraq_jobs_by_state{state="ready"} 0\n' in empty
        assert "duraq_due_jobs 0\n" in empty
        assert empty.endswith("duraq_expired_leases 0\n")

        queue.put("email")
        queue.put("email")
        queue.put("email")
        populated = format_prometheus_stats(queue.stats())
        assert 'duraq_jobs{state="ready",kind="email"} 3\n' in populated
        assert 'duraq_jobs{state="claimed",kind="email"} 0\n' in populated
        assert "duraq_due_jobs 3\n" in populated
    finally:
        queue.close()
