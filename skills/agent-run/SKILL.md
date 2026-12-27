---
name: agent-run
description: Use the shared machine queue before launching heavy local work.
---

# Shared machine resources

Run heavy local commands through `agent-run` from their normal working directory.
Specify `--cores`, `--mem`, and `--est` to suit the workload. Add `--vram`
(such as `--vram 8G`) to any command that runs a model or other work on the
GPU, so GPU jobs from different agents wait for each other instead of
running out of VRAM. Add `--gpu-exclusive` when the job should have the GPU
to itself. Use
`agent-run --status` and `agent-run --stats` to inspect the queue. Keep the
same `XDG_STATE_HOME` across cooperating agents and keep queued commands alive.

Use `--priority background` for deferrable work such as batch renders or
long test sweeps that should yield to other projects. Set a project and
its worktrees with `agent-run --set-priority '~/code/projects/render*' background`.
An explicit flag overrides `AGENT_RUN_PRIORITY`, which overrides the project
rule, and child commands inherit the chosen class.

Your place in the queue is kept. Waits can pass an hour, so give your
command call a long timeout and wait for it. If your command call is killed
or times out while it is still waiting, run the identical command again from
the same directory (or with the same `--key NAME`) within 20 minutes of
being back online. It resumes at the same place and age. Never start a
parallel copy, and never run the work outside the queue because the wait is
long. `agent-run --status` shows waiting and detached tickets.

A single `javac`, `java -jar`, or `ffmpeg` call you expect to finish within
30 seconds may run directly. Queue anything longer, anything you are unsure
about, and anything run in the background. These runs are audited and
overruns are tracked.

Use `--exclusive` for benchmarks and timing measurements that need the
machine to themselves. Keep ordinary builds and tests in the shared queue.
Exclusivity includes the GPU. Set `--cores`, `--mem`, and `--est` as usual.

Read the usage feedback on stderr after each run. For a repeat job, check
`agent-run --suggest --label "…"` first. Use the measured figures to size
your next request and include them in the task status or brief for later runs.

For a read-only browser view across projects, start `agent-run --dashboard`
and open `http://127.0.0.1:8767/` on the same machine. Use `--port N` if the
default port is in use. Stop the dashboard with Ctrl-C.
See the tool README for configuration and usage.
