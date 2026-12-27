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


def recorded(state, start, fill, skip):
    jobs, waits = [], []
    for event in records(state, queue.TELEMETRY):
        when = event["time"] - event["hold_seconds"] - event["wait_seconds"] - start
        if 0 <= when < WINDOW and not (skip and skip in str(event.get("cwd"))):
            used = event.get("usage") or {}
            keys = ("cores", "mem", "vram", "exclusive", "gpu_exclusive", "estimate")
            waits.append(event["wait_seconds"])
            jobs.append(dict(queued=when, seconds=event["hold_seconds"], agent=None,
                             cpu=used.get("avg_cores", event["cores"]),
                             ram=used.get("peak_rss", event["mem"]) * fill,
                             gpu=used.get("peak_vram") or event.get("vram", 0),
                             **{k: event.get(k, 0) for k in keys}))
    return sorted(jobs, key=lambda j: j["queued"]), waits


def request(rng, agent, when):
    """What one more agent asks for next."""
    cores, mem = rng.randint(2, 8), rng.randint(2, 8) * GIB // 2
    vram = 3 * GIB if rng.randrange(3) == 0 else 0
    seconds = rng.randint(20, 120 if vram else 360)
    return dict(queued=when, seconds=seconds, agent=agent, estimate=math.ceil(seconds * 1.2),
                cores=cores, mem=mem, vram=vram, cpu=cores, ram=mem, gpu=vram)


def replay(jobs, extra_class, policy, options):
    # 32 cores, 30 GiB, 16 GiB GPU, 2 GiB VRAM used outside the queue.
    base = queue.budget_for({}, (32, 30 * GIB, (30 - options.outside) * GIB, 0),
                            ("gpu", 16 * GIB, 2 * GIB))
    rng = random.Random(options.seed)
    pending = deque(dict(job, id=str(i), priority="normal") for i, job in enumerate(jobs))
    thinking = [request(rng, agent, rng.randint(0, 420)) for agent in range(options.agents if extra_class else 0)]
    waiting, running, waits = [], [], ([], [])
    now, claim, number = 0, None, 0
    while pending or thinking or waiting:
        while pending and pending[0]["queued"] <= now:
            waiting.append(pending.popleft())
        for job in [j for j in thinking if j["queued"] <= now]:
            thinking.remove(job)
            number += 1
            waiting.append(dict(job, id=f"x{number}", priority=extra_class))
        for job in [j for j in running if j["end"] <= now]:
            running.remove(job)
            # An agent waits for its job, looks at the result, and asks again.
            again = now + rng.randint(60, 420)
            if job["agent"] is not None and again < WINDOW:
                thinking.append(request(rng, job["agent"], again))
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
            waits[job["agent"] is not None].append(now - job["queued"])
            if job.get("protected"):
                policy = replace(policy, last_turn=now)
            continue
        # Jump to the next arrival, release, promotion or overdue backfill opportunity.
        times = [j["end"] for j in running] + [j["queued"] + budget.aging for j in waiting]
        times.extend(j["queued"] for j in (*thinking, *([pending[0]] if pending else ())))
        times.extend(max(j["queued"] + policy.after_seconds, policy.last_turn + budget.aging)
                     for j in waiting if queue.background(j))
        if claim and running:
            shortest = min(j["estimate"] for j in waiting)
            times.extend(j["started"] + j["estimate"] + shortest for j in running)
        now = min((t for t in times if t > now), default=None)
        if now is None:
            raise ValueError("Job cannot fit the simulated host or policy")
    for name, samples in zip(("recorded", "extra"), waits):
        show(extra_class or "none", name, samples)


def show(mode, name, samples):
    if samples:
        samples.sort()
        print(mode, name, len(samples), round(statistics.mean(samples)),
              round(samples[math.ceil(.95 * len(samples)) - 1]), round(samples[-1]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("state", type=Path, help="directory containing telemetry segments")
    parser.add_argument("start", type=int, help="first arrival time, Unix seconds")
    parser.add_argument("--agents", type=int, default=5)
    parser.add_argument("--seed", type=int, default=47)
    parser.add_argument("--fill", type=float, default=.8, help="typical share of its peak memory a job holds")
    parser.add_argument("--outside", type=float, default=9, help="GiB in use outside the queue")
    parser.add_argument("--skip", help="leave out recorded jobs whose directory contains this")
    args = parser.parse_args()
    jobs, waits = recorded(args.state, args.start, args.fill, args.skip)
    settings = queue.priorities.policy(args.state, queue.memory)
    print("extra-class group runs mean-s p95-s max-s")
    show("really", "recorded", waits)
    for mode in (None, "normal", "background"):
        replay(jobs, mode, replace(settings, last_turn=0), args)
