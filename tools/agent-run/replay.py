"""Replay six hours of arrivals with fixed runtimes. Read-only, no commands run."""

import argparse
from collections import deque
from dataclasses import replace
import math
from pathlib import Path
import random
import statistics

import agent_run as queue
from agent_run import GIB
from agent_run_logs import records

WINDOW = 6 * 3600


def arrivals(state, start, agents, seed):
    for event in records(state, queue.TELEMETRY):
        when = event["time"] - event["hold_seconds"] - event["wait_seconds"] - start
        if 0 <= when < WINDOW:
            used = event.get("usage") or {}
            keys = ("cores", "mem", "vram", "exclusive", "gpu_exclusive", "estimate")
            yield dict(queued=when, seconds=event["hold_seconds"], extra=False,
                       cpu=used.get("avg_cores", event["cores"]), ram=used.get("peak_rss", event["mem"]),
                       gpu=used.get("peak_vram") or event.get("vram", 0),
                       **{k: event.get(k, 0) for k in keys})
    rng = random.Random(seed)
    for _ in range(agents):
        when = rng.randint(0, 390)
        while when < WINDOW:
            cores, mem = rng.randint(2, 8), rng.randint(1, 4) * GIB
            vram = 4 * GIB if rng.randrange(3) == 0 else 0
            seconds = rng.randint(20, 360)
            yield dict(queued=when, seconds=seconds, extra=True, estimate=math.ceil(seconds * 1.2),
                       cores=cores, mem=mem, vram=vram, cpu=cores, ram=mem, gpu=vram)
            when += rng.randint(180, 600)


def replay(jobs, extra_class, policy):
    # 32 cores, 30 GiB, 16 GiB GPU. Model 8 GiB RAM and 2 GiB VRAM used outside the queue.
    base = queue.budget_for({}, (32, 30 * GIB, 22 * GIB, 0), ("gpu", 16 * GIB, 2 * GIB))
    pending = deque(dict(job, id=str(i), priority=extra_class if job["extra"] else "normal")
                    for i, job in enumerate(jobs) if extra_class or not job["extra"])
    waiting, running, waits = [], [], ([], [])
    now, claim = 0, None
    while pending or waiting:
        while pending and pending[0]["queued"] <= now:
            waiting.append(pending.popleft())
        running = [j for j in running if j["end"] > now]
        budget = replace(base, policy=policy,
                         live_cores=base.cores - sum(j["cpu"] for j in running if not queue.background(j)),
                         background_cores=base.cores - sum(j["cpu"] for j in running),
                         live_mem=base.live_mem - sum(j["ram"] for j in running),
                         live_vram=base.live_vram - sum(j["gpu"] for j in running))
        order = queue.ordered_waiters(waiting, now, budget.aging, claim, budget=budget, running=running)
        turn = queue.exclusive_turn(order, running, budget)
        claim = turn[0]["id"] if turn[1] == "draining" else None
        picked = queue.select(order, running, budget, now, len(running) < queue.SLOTS, turn)
        if picked:
            job = next(j for j in order if j["id"] == picked)
            waiting = [j for j in waiting if j["id"] != picked]
            running.append(dict(job, started=now, end=now + job["seconds"]))
            waits[job["extra"]].append(now - job["queued"])
            if job.get("protected"):
                policy = replace(policy, last_turn=now)
            continue
        # Jump to the next arrival, release, promotion or overdue backfill opportunity.
        times = [j["end"] for j in running] + [j["queued"] + budget.aging for j in waiting]
        if pending:
            times.append(pending[0]["queued"])
        times.extend(max(j["queued"] + policy.after_seconds, policy.last_turn + budget.aging)
                     for j in waiting if queue.background(j))
        if claim and running:
            shortest = min(j["estimate"] for j in waiting)
            times.extend(j["started"] + j["estimate"] + shortest for j in running)
        now = min((t for t in times if t > now), default=None)
        if now is None:
            raise ValueError("Job cannot fit the simulated host or policy")
    for name, samples in zip(("original", "extra"), waits):
        if samples:
            samples.sort()
            print(extra_class or "none", name, len(samples), round(statistics.mean(samples)),
                  round(samples[math.ceil(.95 * len(samples)) - 1]), round(samples[-1]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("state", type=Path, help="directory containing telemetry segments")
    parser.add_argument("start", type=int, help="first arrival time, Unix seconds")
    parser.add_argument("--agents", type=int, default=5)
    parser.add_argument("--seed", type=int, default=47)
    args = parser.parse_args()
    jobs = sorted(arrivals(args.state, args.start, args.agents, args.seed), key=lambda j: j["queued"])
    settings = queue.priorities.policy(args.state, queue.memory)
    print("extra-class group runs mean-s p95-s max-s")
    for mode in (None, "normal", "background"):
        replay(jobs, mode, replace(settings, last_turn=0))
