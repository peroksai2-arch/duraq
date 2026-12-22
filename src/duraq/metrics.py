"""Format queue snapshots as Prometheus text without running a server."""

from collections.abc import Mapping
from typing import Any


def _label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def format_prometheus_stats(stats: Mapping[str, Any]) -> str:
    """Render a snapshot from Queue.stats() as Prometheus 0.0.4 text.

    Per-kind counts and totals use separate gauge families. This function
    doesn't query or modify the queue or its snapshot.
    """
    lines = [
        "# HELP duraq_jobs Jobs by state and kind.",
        "# TYPE duraq_jobs gauge",
    ]
    for kind, counts in sorted(stats["kinds"].items()):
        label = _label(kind)
        for state, count in sorted(counts.items()):
            lines.append(f'duraq_jobs{{state="{_label(state)}",kind="{label}"}} {count}')

    lines.extend(
        [
            "# HELP duraq_jobs_by_state Jobs by state across all kinds.",
            "# TYPE duraq_jobs_by_state gauge",
        ]
    )
    for state, count in sorted(stats["states"].items()):
        lines.append(f'duraq_jobs_by_state{{state="{_label(state)}"}} {count}')

    lines.extend(
        [
            "# HELP duraq_due_jobs Ready jobs due now.",
            "# TYPE duraq_due_jobs gauge",
            f"duraq_due_jobs {stats['due']}",
            "# HELP duraq_expired_leases Claimed jobs with expired leases.",
            "# TYPE duraq_expired_leases gauge",
            f"duraq_expired_leases {stats['expired_leases']}",
        ]
    )
    return "\n".join(lines) + "\n"
