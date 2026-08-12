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

# --- Phase 2: retries / backoff / idempotency ---

# Full-jitter exponential backoff: delay = random(0, min(RETRY_MAX_DELAY,
# RETRY_BASE_DELAY * 2^(attempts-1))). See ENGINEER_NOTES.md for why full
# jitter over plain or equal-jitter exponential backoff.
RETRY_BASE_DELAY_SECONDS = float(os.environ.get("DISTROQUEUE_RETRY_BASE_DELAY", "2.0"))
RETRY_MAX_DELAY_SECONDS = float(os.environ.get("DISTROQUEUE_RETRY_MAX_DELAY", "60.0"))

# How long an idempotency key reserves its job id before it's eligible to be
# reused. Bounds the keyspace instead of growing it forever.
IDEMPOTENCY_TTL_SECONDS = int(os.environ.get("DISTROQUEUE_IDEMPOTENCY_TTL", str(24 * 3600)))

# How often (seconds) the scheduler process checks the delayed set for jobs
# whose backoff has elapsed, and the max it promotes to the ready list per tick.
SCHEDULER_INTERVAL_SECONDS = float(os.environ.get("DISTROQUEUE_SCHEDULER_INTERVAL", "1.0"))
SCHEDULER_BATCH_SIZE = int(os.environ.get("DISTROQUEUE_SCHEDULER_BATCH_SIZE", "100"))

# --- Phase 3: locking / heartbeats / orphan recovery ---

# How long a per-job lock (and a worker's liveness key) survives without
# renewal before it's treated as lapsed. Renewed on every HEARTBEAT_INTERVAL
# tick, so keep a healthy margin (~3x) over the interval - a couple of
# missed/delayed renewals (GC pause, brief network blip) shouldn't be enough
# to trigger a false "worker is dead" verdict.
LOCK_TTL_SECONDS = float(os.environ.get("DISTROQUEUE_LOCK_TTL", "15.0"))
HEARTBEAT_TTL_SECONDS = float(os.environ.get("DISTROQUEUE_HEARTBEAT_TTL", "15.0"))
HEARTBEAT_INTERVAL_SECONDS = float(os.environ.get("DISTROQUEUE_HEARTBEAT_INTERVAL", "5.0"))

# How often (seconds) the reaper sweeps worker processing lists for jobs
# whose lock has lapsed.
REAPER_INTERVAL_SECONDS = float(os.environ.get("DISTROQUEUE_REAPER_INTERVAL", "5.0"))
