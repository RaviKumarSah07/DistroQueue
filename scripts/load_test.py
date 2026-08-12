"""Load test: submit jobs concurrently against the HTTP API, then track
completion to report throughput and latency percentiles.

Two different things get measured, on purpose: submit throughput (how fast
the API front door accepts work) and completion throughput (jobs actually
finished per second, wall-clock) — a queue can happily accept work far
faster than it can drain it, and the gap between those two numbers *is*
queueing, not a bug.

Latency is sampled rather than tracked for every job: polling every single
job id individually would make the load generator's own HTTP traffic scale
with --jobs, which would make it part of the bottleneck it's trying to
measure. Completion *count* comes cheaply from one GET /stats call per
poll tick regardless of how many jobs are in flight; a bounded sample
(default 200) is tracked individually to compute latency percentiles.

Usage:
    python scripts/load_test.py --jobs 1000 --concurrency 100
    python scripts/load_test.py --jobs 500 --concurrency 50 --task slow_echo
"""

from __future__ import annotations

import argparse
import asyncio
import time

import httpx

TASK_PAYLOADS = {
    "add": {"args": [1, 1], "kwargs": {}},
    "slow_echo": {"args": [], "kwargs": {"message": "load-test", "delay": 0.05}},
}


async def submit_all(
    client: httpx.AsyncClient, api_url: str, task: str, n_jobs: int, concurrency: int
) -> dict[str, float]:
    sem = asyncio.Semaphore(concurrency)
    payload = TASK_PAYLOADS.get(task, {"args": [], "kwargs": {}})

    async def submit_one() -> tuple[str, float]:
        async with sem:
            resp = await client.post(f"{api_url}/jobs", json={"task_name": task, **payload})
            resp.raise_for_status()
            return resp.json()["id"], time.time()

    results = await asyncio.gather(*(submit_one() for _ in range(n_jobs)))
    return dict(results)


async def track_to_completion(
    client: httpx.AsyncClient,
    api_url: str,
    submit_times: dict[str, float],
    baseline_done: int,
    n_jobs: int,
    sample_size: int,
    poll_interval: float,
    timeout: float,
) -> tuple[dict[str, float], float]:
    """Returns (sampled job_id -> completion_time, wall-clock time the
    aggregate done-count last increased) by polling /stats for the
    aggregate count and a bounded sample of individual jobs for latency.
    """
    sample_ids = list(submit_times)[:sample_size]
    pending_sample = set(sample_ids)
    completion_times: dict[str, float] = {}
    last_progress_time = time.time()
    deadline = time.time() + timeout

    while time.time() < deadline:
        stats_resp = await client.get(f"{api_url}/stats")
        stats_resp.raise_for_status()
        stats = stats_resp.json()
        done = stats["succeeded"] + stats["dead"] - baseline_done

        if pending_sample:
            results = await asyncio.gather(
                *(client.get(f"{api_url}/jobs/{jid}") for jid in pending_sample)
            )
            now = time.time()
            for jid, resp in zip(list(pending_sample), results):
                if resp.status_code == 200 and resp.json()["state"] in ("succeeded", "dead"):
                    completion_times[jid] = now
                    pending_sample.discard(jid)

        if done >= n_jobs:
            last_progress_time = time.time()
            break
        last_progress_time = time.time()
        await asyncio.sleep(poll_interval)

    return completion_times, last_progress_time


def percentile(sorted_values: list[float], p: float) -> float:
    if not sorted_values:
        return float("nan")
    idx = min(len(sorted_values) - 1, int(len(sorted_values) * p))
    return sorted_values[idx]


async def run(
    api_url: str, n_jobs: int, concurrency: int, task: str, sample_size: int,
    poll_interval: float, timeout: float,
) -> None:
    async with httpx.AsyncClient(timeout=30.0) as client:
        baseline = (await client.get(f"{api_url}/stats")).json()
        baseline_done = baseline["succeeded"] + baseline["dead"]

        print(f"submitting {n_jobs} '{task}' jobs at concurrency={concurrency} ...")
        submit_start = time.time()
        submit_times = await submit_all(client, api_url, task, n_jobs, concurrency)
        submit_end = time.time()

        print(f"submitted in {submit_end - submit_start:.2f}s, waiting for completion ...")
        completion_times, finished_at = await track_to_completion(
            client, api_url, submit_times, baseline_done, n_jobs, sample_size,
            poll_interval, timeout,
        )

    submit_duration = submit_end - submit_start
    submit_throughput = n_jobs / submit_duration if submit_duration > 0 else float("inf")

    total_duration = finished_at - submit_start
    completion_throughput = n_jobs / total_duration if total_duration > 0 else float("inf")

    latencies = sorted(
        completion_times[jid] - submit_times[jid] for jid in completion_times
    )

    print()
    print(f"=== results ({task}, jobs={n_jobs}, concurrency={concurrency}) ===")
    print(f"submit throughput:     {submit_throughput:8.1f} jobs/sec")
    print(f"completion throughput: {completion_throughput:8.1f} jobs/sec")
    print(f"total wall time:       {total_duration:8.2f} s")
    if latencies:
        print(f"latency sample size:   {len(latencies)}")
        print(f"latency p50:           {percentile(latencies, 0.50) * 1000:8.1f} ms")
        print(f"latency p90:           {percentile(latencies, 0.90) * 1000:8.1f} ms")
        print(f"latency p99:           {percentile(latencies, 0.99) * 1000:8.1f} ms")
        print(f"latency max:           {latencies[-1] * 1000:8.1f} ms")
    else:
        print("no sampled jobs completed within timeout - system may be saturated")


def main() -> None:
    parser = argparse.ArgumentParser(description="DistroQueue load test")
    parser.add_argument("--jobs", type=int, default=200)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--task", default="add", choices=sorted(TASK_PAYLOADS))
    parser.add_argument("--api-url", default="http://127.0.0.1:8000")
    parser.add_argument("--sample-size", type=int, default=200)
    parser.add_argument("--poll-interval", type=float, default=0.25)
    parser.add_argument("--timeout", type=float, default=120.0)
    args = parser.parse_args()

    asyncio.run(
        run(
            args.api_url, args.jobs, args.concurrency, args.task,
            args.sample_size, args.poll_interval, args.timeout,
        )
    )


if __name__ == "__main__":
    main()
