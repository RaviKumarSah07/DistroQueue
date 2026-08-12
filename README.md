# DistroQueue

A distributed job scheduler in the shape of a mini-Celery: an HTTP API to
submit jobs, worker processes that pull and execute them, retries with
jittered exponential backoff, a dead-letter queue for jobs that never
recover, and Redis-based distributed locking with fencing tokens so a
worker that stalls (not just crashes) can't silently corrupt a job another
worker has since taken over.

Built as a systems-engineering portfolio project — the point is the
coordination logic, not the task-execution happy path. `DESIGN.md` has the
tradeoffs and what a production system would do differently.

## Benchmarks

Measured with `scripts/load_test.py` against a local Redis (Docker) on the
dev machine this was built on — not a tuned production box, just enough to
show the shape of the system's behavior. Full methodology, including a
load-test design mistake that had to be diagnosed and fixed before these
numbers meant anything, is in `ENGINEER_NOTES.md` (not committed — see
below).

**Throughput scales with worker count when the task is the bottleneck.**
300 `slow_echo` jobs (artificial 50ms task duration), same submission
burst, different worker counts:

| Workers | Completion throughput | Theoretical max (workers ÷ 0.05s) | Efficiency | p50 latency | p99 latency |
|---|---|---|---|---|---|
| 1 | 17.7 jobs/s | 20.0 jobs/s | 88.5% | 5.76s | 16.81s |
| 4 | 69.6 jobs/s | 80.0 jobs/s | 87.0% | 2.53s | 3.12s |

4x the workers → **3.93x the throughput**, at consistent ~87-88%
efficiency (the gap from 100% is claim/execute/ack overhead on top of the
task's own sleep). The latency spread is queueing theory made visible: at
1 worker, submission (~190/s) vastly outpaces service (~20/s), so a large
backlog forms and p99 balloons to 16.8s; at 4 workers, service capacity
(~80/s) is much closer to arrival rate, so the gap between p50 and p99
shrinks by 5x.

**For a near-instant task, worker count stops being the bottleneck.** 300
`add` jobs (sub-millisecond task body):

| Workers | Submit throughput | Completion throughput | p50 latency |
|---|---|---|---|
| 1 | 180.7 jobs/s | 114.1 jobs/s | 2085ms |
| 4 | 183.9 jobs/s | 112.3 jobs/s | 2094ms |

Adding workers here does *not* help — and that's a correct, diagnosed
result, not a bug. With work this cheap, the ceiling is the per-job
Redis/API round-trip overhead (claim, lock, ack — a handful of round trips
per job), not how many workers are available to run it. Confirmed by
measuring raw Redis round-trip latency directly (~0.48ms/op, single
connection) and cross-checking against individual workers' own log
timestamps (each completing an `add` job in 3-6ms) — both were far faster
than the observed system-wide ceiling, which is what pointed at the load
generator's own submission rate, not worker capacity, as the actual limit
for this specific task shape.

## Chaos test

`scripts/chaos_test.py` hard-kills a worker mid-execution of a real job
(`psutil` process kill — no cooperation, no graceful shutdown path) and
confirms a *different* worker detects the orphaned claim and finishes it.
Self-contained: it launches its own workers/scheduler/reaper and talks to
the broker directly, so it's reproducible with one command, not a manual
procedure. Actual output from a run:

```
=== DistroQueue chaos test: hard-kill a worker mid-job ===
launching chaos-a, chaos-b, scheduler, reaper (queue='chaos-test') ...
submitted job=2baf8fb2877a46a687d32a0b37ca0617 (slow_echo, delay=12s)
claimed by worker=chaos-b after 0.20s
hard-killed worker=chaos-b (pid=5556) mid-execution
reassigned to worker=chaos-a after 5.86s (attempt 2)

PASS
  original worker : chaos-b (hard-killed mid-execution)
  recovered by    : chaos-a
  attempts        : 2
  last_error      : worker 'chaos-b' went silent (lock lapsed) - job orphaned
  result          : 'chaos-test-survivor'
  detect+recover  : 5.86s (kill -> reassigned)
  total time      : 18.00s (submit -> completed)
```

The job was never resubmitted by a human — the reaper detected the lapsed
lock, rescheduled it through the normal backoff path, the scheduler
promoted it back to the ready queue, and a live worker picked it up, all
without anyone touching the queue by hand.

## Architecture

```mermaid
flowchart LR
    Client((Client)) -->|POST /jobs| API[FastAPI]
    API -->|persist + enqueue| Redis[(Redis)]

    Redis -->|BLMOVE claim + lock| W1[Worker]
    Redis -->|BLMOVE claim + lock| W2[Worker]
    Redis -->|BLMOVE claim + lock| W3[Worker N]

    W1 -->|fenced ack: success / retry / DLQ| Redis
    W2 -->|fenced ack| Redis
    W3 -->|fenced ack| Redis

    Sched[Scheduler] <-->|promote due retries| Redis
    Reap[Reaper] <-->|detect lapsed locks, requeue orphans| Redis

    Redis -->|GET /stats, /workers| Dash[Dashboard]
```

Four process types, all standalone (no shared parent, can run on
different machines against the same Redis):

- **API** (`distroqueue.api`) — thin HTTP front door. Validates, persists,
  pushes onto the ready list, returns immediately. Never blocks on a worker.
- **Worker** (`distroqueue.worker`) — claims one job at a time
  (`BLMOVE`, atomic), runs it, reports success/failure through a
  fencing-token-checked write. A background thread renews its lock and
  liveness heartbeat while a job is in flight — the only concurrency
  inside a worker process, and it never touches task code.
- **Scheduler** (`distroqueue.scheduler`) — moves jobs whose retry backoff
  has elapsed from the delayed set back onto the ready list.
- **Reaper** (`distroqueue.reaper`) — sweeps for jobs whose lock has
  lapsed (worker went silent) and requeues them through the same
  backoff-or-DLQ path a normal task failure goes through.

See `ENGINEER_NOTES.md` for the reasoning behind every one of these
(kept locally, not committed — see "Two tracking files" below).

## Quickstart

Prerequisites: Python 3.10+, Docker.

```bash
# 1. Redis (mapped to host port 6391 — see note below)
docker compose up -d

# 2. Install
python -m venv .venv
.venv/Scripts/activate        # Windows; use `source .venv/bin/activate` on macOS/Linux
pip install -e ".[dev]"

# 3. Tests
pytest

# 4. Run the stack (separate terminals)
python -m uvicorn distroqueue.api:app --port 8000
python -m distroqueue.worker --id worker-1
python -m distroqueue.worker --id worker-2   # optional - run as many as you want
python -m distroqueue.scheduler
python -m distroqueue.reaper

# 5. Submit a job
curl -X POST http://127.0.0.1:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_name": "add", "args": [7, 35]}'

# 6. Watch it live
open http://127.0.0.1:8000/dashboard
```

> **Port note:** `docker-compose.yml` maps Redis to host port **6391**,
> not the default 6379 — pick a free port for your own machine if 6391 is
> also taken (`DISTROQUEUE_REDIS_URL` env var overrides the default
> everywhere). Check `docker ps` before assuming a default port is free;
> this repo's dev machine already had four other projects' Redis
> containers running.

### Dashboard

![DistroQueue dashboard showing live queue depth, job outcome tiles, and worker status](dashboard/screenshot.png)

Served at `GET /dashboard` from the same API process (so its `fetch()`
calls are same-origin — no CORS setup needed). Polls `/stats` and
`/workers` every 1.5s: queue depth over time (ready / delayed / dead-letter),
cumulative job outcomes, and live worker liveness.

### Proof scripts

```bash
# Throughput and latency at a given job count / concurrency / task
python scripts/load_test.py --jobs 300 --concurrency 50 --task add
python scripts/load_test.py --jobs 300 --concurrency 50 --task slow_echo

# Self-contained chaos test (spins up its own workers, kills one, verifies recovery)
python scripts/chaos_test.py
```

## API

| Method | Path | What |
|---|---|---|
| `POST` | `/jobs` | Submit a job: `{task_name, args, kwargs, queue?, max_attempts?, idempotency_key?}` → `202 {id, state}` |
| `GET` | `/jobs/{id}` | Full job record: state, attempts, result, last_error, timestamps |
| `GET` | `/stats?queue=default` | Queue depths (ready/delayed/dlq) + cumulative outcome counters |
| `GET` | `/workers` | Worker ids with a currently-live heartbeat |
| `GET` | `/dashboard` | The live dashboard |
| `GET` | `/healthz` | Liveness check |

Tasks are registered with a decorator, mirroring Celery's `@app.task` —
see `tasks/demo_tasks.py`:

```python
from distroqueue.registry import task

@task()
def send_email(to: str, subject: str) -> str:
    ...
```

Workers import task modules by dotted path (`--tasks-module`, defaults to
`tasks.demo_tasks`) — a worker has to import a module before it can run
anything registered in it, the same way Celery workers need `-A`/`--include`.

## Project layout

```
distroqueue/
  api.py          FastAPI submission API + dashboard route
  broker.py       every Redis operation lives here (see its module docstring)
  worker.py       claim -> execute -> fenced ack, + lock/heartbeat renewal thread
  scheduler.py    promotes due retries from the delayed set
  reaper.py       detects and requeues orphaned jobs
  registry.py     @task decorator
  models.py       Job record schema
  config.py       env-driven settings
tasks/
  demo_tasks.py   sample jobs used for testing/load/chaos
scripts/
  load_test.py
  chaos_test.py
dashboard/
  index.html
tests/
docker-compose.yml
DESIGN.md
```

## Two tracking files (not in this repo, on purpose)

`SESSION.md` and `ENGINEER_NOTES.md` exist in the working directory but
are gitignored from the first commit. `ENGINEER_NOTES.md` in particular is
where all of the actual engineering reasoning behind this project lives —
written phase by phase, before the corresponding code, including the
tradeoffs considered and rejected, the bugs found by actually running
things instead of just reading the code, and the couple of times a first
attempt at proving something (the chaos test, the load test comparison)
turned out to be silently wrong and had to be diagnosed. It's personal
working notes, kept local by design — this README and `DESIGN.md` are the
parts meant to travel with the code.
