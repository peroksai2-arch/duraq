"""Example handlers. Run with:

duraq jobs.db put send_email '{"to": "someone@example.com"}'
duraq jobs.db work -m examples.handlers -c 4
"""

from __future__ import annotations

import random
import time

import duraq

worker = duraq.Worker(duraq.Queue("jobs.db"), heartbeat=10)


@worker.task("send_email")
def send_email(job: duraq.Job) -> None:
    to = job.payload["to"]
    if random.random() < 0.3:
        raise ConnectionError("smtp timeout")  # will retry with backoff
    print(f"sent email to {to} (attempt {job.attempts})")


@worker.task("resize_image")
def resize_image(job: duraq.Job) -> None:
    if not job.payload.get("path"):
        raise duraq.Drop("no path given")  # goes straight to dead, no retries
    time.sleep(0.5)
    print(f"resized {job.payload['path']}")


@worker.task("poll_external")
def poll_external(job: duraq.Job) -> None:
    ready = random.random() < 0.5
    if not ready:
        raise duraq.Retry(delay=5, reason="upstream not ready")  # custom delay
    print("external job finished")
