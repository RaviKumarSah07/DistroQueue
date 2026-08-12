"""Scheduler process entrypoint: `python -m distroqueue.scheduler`.

Standalone process, same philosophy as the worker — but its job is time,
not task execution. On an interval, it promotes jobs whose retry backoff
has elapsed from the delayed set into the ready list, where workers already
know how to find them. Deliberately separate from worker.py: a worker's
loop is "claim work, run it"; layering "also manage the delayed set" onto
that would give it two unrelated responsibilities. See ENGINEER_NOTES.md
for why running more than one of these concurrently is safe (the promotion
itself is atomic, so it's fine, just redundant, to run two).
"""

from __future__ import annotations

import argparse
import logging
import time

from distroqueue import broker, config

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s"
)
log = logging.getLogger("distroqueue.scheduler")


def run(queue: str, redis_url: str) -> None:
    r = broker.get_redis(redis_url)
    log.info(
        "scheduler starting | queue=%s | interval=%ss | batch=%d",
        queue,
        config.SCHEDULER_INTERVAL_SECONDS,
        config.SCHEDULER_BATCH_SIZE,
    )
    while True:
        moved = broker.promote_due_jobs(r, queue, limit=config.SCHEDULER_BATCH_SIZE)
        if moved:
            log.info("promoted %d due job(s): %s", len(moved), moved)
        time.sleep(config.SCHEDULER_INTERVAL_SECONDS)


def main() -> None:
    parser = argparse.ArgumentParser(description="DistroQueue scheduler process")
    parser.add_argument("--queue", default=config.DEFAULT_QUEUE)
    parser.add_argument("--redis-url", default=config.REDIS_URL)
    args = parser.parse_args()

    run(args.queue, args.redis_url)


if __name__ == "__main__":
    main()
