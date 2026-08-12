# DESIGN.md

Tradeoffs made building DistroQueue, and what a production system —
Celery, Sidekiq, Temporal — would do differently, and why that's usually
the right call for them and was usually not the right call for a project
whose purpose is demonstrating an understanding of the underlying
mechanisms rather than shipping a system other teams depend on.

## Delivery semantics: at-least-once, not exactly-once

DistroQueue guarantees a submitted job is *attempted* at least once —
failures retry, crashed workers get detected and their jobs reassigned.
It does not guarantee a job's task function runs exactly once.

This isn't a shortcut; it's close to a hard limit. "Run the job" and
"record that it ran" are operations against two different systems in
general (Redis, plus whatever external thing the task touches), and there
is no way to commit both atomically when the second one is arbitrary code
this project doesn't control. Concretely: a worker can finish a task's
real side effect and then stall or crash *before* its ack is recorded — at
that point the job looks incomplete from the queue's point of view and
will legitimately be retried, running the side effect again.

What DistroQueue does provide, precisely:

- **Idempotency keys** prevent a duplicate *submission* (e.g. a client
  retrying a timed-out request) from creating a second job. They do
  nothing for the *same* job being retried by DistroQueue's own
  machinery — that's a different problem with a different owner.
- **Fencing tokens** prevent a worker that's stalled past its lock's TTL,
  then resumed, from corrupting a job's record after it's been reassigned
  to someone else. They don't prevent that worker from having already run
  the task body before finding out it lost the claim.

Getting to "effectively exactly-once" requires the task body itself to be
idempotent (safe to run more than once), which is a property of the task
author's code, not something a queue can impose on arbitrary functions.
This is also how production systems actually handle it — Celery, Sidekiq,
SQS all provide at-least-once and lean on idempotent consumers, not on
some queue-level trick that makes exactly-once free.

## Redis over Postgres — and its consequence

Redis was chosen (see `README.md`/committed-decisions) largely because it
lets the queue, the delayed-retry schedule, the DLQ, and the distributed
lock all live in one coordination substrate. The cost: Redis's default
persistence (RDB snapshots) can lose the last few seconds of writes on a
hard crash. This repo's `docker-compose.yml` enables AOF with
`appendfsync everysec`, bounding that window to about a second — better
than the default, still not the durability guarantee a WAL-backed
Postgres table would give for free.

A Postgres-backed queue using `SELECT ... FOR UPDATE SKIP LOCKED` (the
pattern used by River, GoodJob, Oban) is a legitimate, arguably more
durable alternative, at the cost of needing a second system (Redis, or
Postgres advisory locks) for the distributed locking this project set out
to demonstrate.

## Hand-rolled reliable-queue pattern instead of Redis Streams

Orphan detection here is built from primitives: lists, a per-worker
"processing" list, a lock key with a TTL, and a reaper that polls for
lapsed locks. Redis Streams (`XADD`/`XREADGROUP`/`XACK`/`XCLAIM`) provide
consumer groups with an automatic pending-entries list and `XCLAIM` for
reassigning timed-out messages — nearly this exact mechanism, built in.

A production rebuild should almost certainly use Streams (or hand this
whole layer to Kafka/SQS) instead of a hand-rolled reaper: reinventing
pending-entry tracking is undifferentiated work. It was deliberately not
used here because the entire value of this project is demonstrating an
understanding of *how* that mechanism works — using the built-in version
would produce a working system while hiding the exact part meant to be
shown.

## Fencing tokens: real, but not maximally rigorous

The lock/fencing implementation here (a UUID token, compared with a Lua
script before any write) closes the specific failure mode it targets: a
worker that stalls past its lock's TTL and then tries to write a stale
outcome after reassignment. It stops short of the fully rigorous version
of fencing, which requires the *protected resource itself* — not just the
lock — to reject writes carrying an out-of-order token, typically via a
monotonically increasing counter checked at the storage layer (this is
Martin Kleppmann's core critique of naive distributed-lock usage). Doing
that properly here would mean the job store enforcing token ordering on
every write, which is real additional machinery for a gap this project's
scope doesn't need closed.

Similarly, the reaper's orphan-recovery write is intentionally unfenced
(there's no valid token left to check once a lock has lapsed) and is not
wrapped in a compare-and-swap against the job's last-known state. That
leaves one narrow, named race — a job finishing at almost exactly the
moment its lock lapses can, rarely, be recorded as failed-and-retried
instead of succeeded, if the reaper's sweep and the worker's legitimate
ack land in the same small window. Bounded, non-silent (it shows up as an
extra retry, not data loss), and left open deliberately rather than
closed with another layer of Lua for a corner case this narrow.

## No task cancellation

A worker whose lock renewal fails (because it's been fenced out mid-task)
logs a warning but keeps running the task to completion — Python doesn't
offer clean cooperative cancellation without the task author polling a
cancellation flag themselves, which this project doesn't impose on task
code. A production framework built around cancellation (Temporal's
workflow model, for instance) makes this a first-class concept instead of
an afterthought.

## Single default-scope queue, no priority or routing

Jobs carry a `queue` name (cheap to add, so it was), but nothing here
does priority ordering or routing rules between queues — a worker just
consumes the one queue it's told to. Celery and Sidekiq both build
non-trivial routing and priority systems on top of this same basic
primitive; out of scope for what this project set out to prove.

## No auth, no multi-tenancy, no rate limiting on the API

`POST /jobs` is wide open. Fine for a local demo, not for anything
reachable outside a trusted network. Production would add authentication,
per-caller rate limits, and payload size/validation limits before this
API should be exposed anywhere.

## Single Redis instance — no HA story

One Redis container, no replication, no Sentinel/Cluster failover. If it
goes down, the whole system stops (and, per the durability section above,
up to ~1s of writes could be lost). A production deployment needs Redis
HA — Sentinel for automatic failover at minimum — and would need to
re-examine whether the Lua scripts here still make sense under Cluster's
key-slot sharding (they're already scoped to keys sharing a job or queue
name, which helps, but this hasn't been tested against a real cluster).

## What Celery, Sidekiq, and Temporal add that this doesn't attempt

- **Celery** — pluggable brokers and result backends, task routing and
  rate limiting, workflow primitives (chains, groups, chords) for
  composing multi-step pipelines, worker pool types (prefork/eventlet/
  gevent) for different I/O-vs-CPU task mixes, and a mature monitoring
  ecosystem (Flower). DistroQueue's worker is deliberately the simplest
  possible version of a Celery prefork worker: one job at a time, nothing
  else.
- **Sidekiq** — similar ecosystem on the Ruby side, plus (in its paid
  tiers) reliable push guarantees, unique-job constraints, and batch
  jobs with completion callbacks — closer to workflow composition than a
  single job.
- **Temporal** is a different category of system, not just a fancier
  queue: it durably persists a workflow's *entire execution history* and
  replays it on recovery, so a multi-step business process can resume
  exactly where it left off after a crash — not just retry one function
  call, but resume a whole sequence of them with intermediate state
  intact. That's a fundamentally stronger guarantee than anything here,
  bought at the cost of a much more constrained programming model
  (workflow code has to be deterministic and replay-safe). DistroQueue
  retries *jobs*; Temporal resumes *workflows*. Worth knowing the
  difference exists even though building it was out of scope here.

## What stayed in scope, and why that was the right call for this project

Every decision above trades some production-grade rigor for staying
inside what a single-Redis, single-repo, learning-focused project can
actually demonstrate cleanly: atomic claiming, retries with jittered
backoff, a dead-letter queue, fencing-token locks, heartbeat-based orphan
recovery, and load/chaos tests that produce real numbers instead of
claims. That's the actual subject matter this project set out to prove an
understanding of — the production gaps listed above are the honest
boundary of that scope, not blind spots.
