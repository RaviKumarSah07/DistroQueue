"""Environment-driven settings. Everything here has a sane local default so
`docker compose up` + running the API/worker directly just works, but every
value is overridable so Compose services (or a real multi-machine deployment)
can override without touching code.
"""

from __future__ import annotations

import os

REDIS_URL = os.environ.get("DISTROQUEUE_REDIS_URL", "redis://localhost:6391/0")

DEFAULT_QUEUE = os.environ.get("DISTROQUEUE_DEFAULT_QUEUE", "default")

DEFAULT_MAX_ATTEMPTS = int(os.environ.get("DISTROQUEUE_MAX_ATTEMPTS", "3"))

# How long (seconds) a worker's BLMOVE blocks waiting for a job before
# looping again. Short enough that a worker notices shutdown signals /
# config changes promptly, long enough to not busy-poll Redis.
WORKER_POLL_TIMEOUT_SECONDS = int(os.environ.get("DISTROQUEUE_POLL_TIMEOUT", "5"))
