# agent-run

A cooperative Linux batch queue shared by every project using the same account
and state directory. Requires Python 3.9+ and a local filesystem with `flock`
support. The crash test also uses Linux pidfds (Linux 5.3+).

```sh
ln -s "$PWD/agent-run" ~/.local/bin/agent-run
agent-run --mem 4G --cores 4 --est 10m --label "Build" -- make test
agent-run --priority background --cores 2 --mem 1G --est 3m -- make thumbnails
agent-run --vram 10G --cores 2 --mem 4G --label "Whisper" -- python transcribe.py
agent-run --exclusive --cores 2 --mem 2G --est 1m --label "Frame timing" -- ./measure
agent-run --status
agent-run --stats
agent-run --bypasses
agent-run --suggest --label "Build"
agent-run --dashboard
agent-run --audit-transcripts
agent-run --update
```

Add `~/.local/bin` to `PATH` if needed. Arguments after `--` go straight to the
command. Maven defaults to 4 cores and 4 GiB. A Java `bench run` defaults to
3 GiB and reads its core estimate from `--jobs` (4 cores when absent).
Other commands default to 4 cores and 2 GiB. Set explicit estimates for jobs
whose resource use is known. Memory accepts bytes or binary `K`, `M`, and `G`.
Duration accepts seconds or `s`, `m`, and `h` suffixes and defaults to ten
minutes. It determines queue order and has no effect on execution time.

Use `--java-cores` to append `-XX:ActiveProcessorCount=<cores>` to the child's
`JAVA_TOOL_OPTIONS`. Tune worker counts and JVM limits in the command when
needed. Reservations and live checks are advisory. Commands launched outside
the runner, or jobs that use more than their estimates, can still saturate the
machine.

Use `--exclusive` for benchmarks and timing measurements that need the shared
machine to themselves. Keep ordinary builds and tests in the shared queue.
Machine exclusivity includes the GPU and works without detectable GPU counters.
Job estimates and hints such as `--cores` with `--java-cores` still apply.

## Background work

Use `background` for work that can wait for spare capacity, such as a batch
of renders. The default is `normal`. Choose a class with `--priority`, then
`AGENT_RUN_PRIORITY`, then a project rule, in decreasing order of precedence.
The command inherits the resolved class in `AGENT_RUN_PRIORITY`. Nested
launchers still need their own resources, so avoid waiting inside a job
that holds all the capacity its child needs.

```sh
agent-run --set-priority '~/code/projects/render*' background
agent-run --list-priorities
agent-run --priority normal -- make test
agent-run --remove-priority '~/code/projects/render*'
```

Quote the glob so the shell leaves it intact. It matches the absolute
working directory or any parent, including sibling worktrees with a common
prefix. The last matching rule wins. Use the same pattern to remove it.
Changes apply to new submissions. Re-attach from the same priority class.

The rules and optional limits live in `priorities.json` alongside
`config.json`. The commands above update only `projects`. Replace the file
atomically to adjust the limits, which are reread at each poll. Defaults are

```json
{
  "projects": {},
  "max_mem": "8G",
  "max_vram": "6G",
  "keep_mem": "4G",
  "keep_vram": "4G",
  "after_seconds": 900
}
```

* Normal jobs go first. Background jobs use spare cores and leave the
  `keep_*` amounts free in both the reservations and the live readings.
  Set either to `"0"` to disable that margin. On a smaller machine the sum
  of a request and its margin is capped at the corresponding machine budget.
  CPU-only jobs never need spare VRAM.
* A background waiter cannot start a drain. It can run beside a blocked
  normal job only when the two can share memory, GPU and slots, or when it
  fits the existing normal machine-exclusive backfill window. Estimates
  can be wrong. Running commands are never suspended or requeued.
* The `max_*` limits cap **total background reservations**, even on a
  protected turn. Requests larger than a cap fail immediately. All running
  jobs count against memory and VRAM. An unexpectedly large job, a future
  exclusive request or a GPU conflict can still cause a wait.
* Normal jobs can reclaim background cores. The short CPU sample subtracts
  measured background CPU time from the same window. The load-average
  fallback stays conservative. On Linux with a systemd user manager,
  `busctl` puts just the child in its own scope with `CPUWeight=idle` (1
  before systemd 252) and `IOWeight=1`. Actual sharing depends on the
  controllers and I/O scheduler. Without a scope the command uses nice 19
  and attempts idle I/O priority with `ionice`. That fallback gives weaker
  isolation between cgroups.
* The scope is bound to the unit the launcher runs in. When an agent and
  everything in its scope is stopped, its background commands stop too, as
  they would have done inside. If memory runs out all the same, the kernel
  picks background commands first (`oom_score_adj` 500).

### How long can a background job wait?

One exception prevents normal arrivals from continually refilling a scarce
resource. After 900 seconds the oldest live background ticket can take a
**protected turn** in the aged queue. It keeps its low OS weights and can
borrow CPU and the extra `keep_*` margins. It can hold back conflicting
refills until it fits. Physical memory, VRAM, both ceilings, lease slots and
exclusivity still apply. Only one protected lease runs at once. Other
background jobs still need spare capacity.

More precisely, let A be `aging_seconds` (300 by default). A ticket is due
at the later of its arrival plus `after_seconds` and the last protected
start plus A. Once due, oldest and free of a previous protected lease, it
enters the aged queue with ordering time **due minus A**. This puts normals
waiting since the previous turn ahead of it. Later arrivals cannot jump
that position. An existing exclusive drain keeps its turn.

Suppose conflicting leases clear within H seconds of a drain, including
any backfill, and live checks and polling take at most P seconds after
that. With N earlier heads, the start bound is **(N + 1) × (H + P)** more
seconds. Each head blocks conflicting refills and removes one predecessor
when it starts. Apply the same rule in order to older background tickets.
This assumes stable limits, upgraded launchers and no older detached
tickets returning. There is no fixed wall-clock bound
when a lease runs forever, external users keep memory full or a launcher
stops polling. The continuous-arrival test exercises both a full machine
and successive protected turns.

## GPU memory

Pass `--vram SIZE` for any job that loads a model or other work onto the GPU.
VRAM is reserved like cores and memory: jobs whose combined `--vram` exceeds
the GPU budget wait, and the live check also waits while the GPU's measured
free VRAM (minus the reserve) is below the request. Only jobs with a VRAM
reservation wait for free VRAM. A `--vram` request fails immediately when no
GPU budget is available or the request is larger than the budget.

The GPU is read from the amdgpu sysfs counters
(`/sys/class/drm/card*/device/mem_info_vram_*`). By default the card with the
most VRAM is used, which skips integrated graphics. Set `gpu` in `config.json`
to a card name such as `"card1"` or a PCI address such as `"0000:03:00.0"`
(stable across boots) to choose one. The default reserve is the smaller of
1 GiB or one eighth of VRAM, on top of whatever the desktop is already using.
`reserve_vram` and `max_vram` override it. Other GPU vendors are not detected
yet, so `--vram` requests fail on them.

Add `--gpu-exclusive` when a job should have the GPU to itself, for example a
model run that would otherwise share GPU compute with another model. It
waits until no other `--vram` or exclusive job is running, and while it runs
no other GPU job starts. Shared CPU-only jobs can still run. Combine it with
`--vram` to also apply the VRAM checks.

Reservations only cover jobs that go through agent-run. A model server that
stays loaded outside the queue (for example a resident Ollama or llama.cpp
server) shows up only through the live check. A job that keeps a model resident
after its command exits is not accounted for.

## Updating

`agent-run --update` fast-forwards the Git checkout that holds the running
`agent_run.py` to its branch's upstream. The checkout is found by resolving
symlinks, so it works wherever the clone or the command link lives. Local
commits or conflicting edits stop the update and leave the checkout
unchanged. Run `install.sh` again when the update reports that it changed,
and restart a running dashboard to load the new version.

Priority support can roll out while older launchers wait. Keep the same
state directory and leave `config.json` unchanged. New launchers keep
background tickets in `waiting-background/`, invisible to old elections,
and use the same slot files for running jobs. While a pre-priority waiter
is active, new launchers use the old CPU accounting and defer new background
starts. Once those waiters start or detach, full priority handling resumes.

## Budget and ordering

All agents on this account should use the same `XDG_STATE_HOME`. State lives in
`${XDG_STATE_HOME:-~/.local/state}/agent-run/`. From the host's online CPU count
and Linux `MemTotal`, the default reserve is the smaller of one quarter of the resource or 4 cores / 6 GiB respectively. Admission considers both outstanding
reservations, current `MemAvailable`, and busy CPU cores sampled from Linux
`/proc/stat`. The roughly one-second sample is shared across launchers and
shown in the dashboard. New leases are charged against that sample until
their start falls outside its window. The one-minute load average is used
when CPU counters are unavailable and remains visible for diagnosis.
A request larger than the static budget fails with an error.

Override defaults by creating `config.json` in the state directory. Every key
is optional. Example with lower caps and the default desktop reserves and aging:

```json
{
  "reserve_cores": 4,
  "reserve_mem": "6G",
  "max_cores": 20,
  "max_mem": "18G",
  "aging_seconds": 300,
  "gpu": "0000:03:00.0",
  "reserve_vram": "1G",
  "ticket_seconds": 1200,
  "reattach": true,
  "ticket_offline_pause": true,
  "connectivity_targets": ["api.anthropic.com:443", "chatgpt.com:443"]
}
```

Limits are reread during admission. Publish config changes by replacing the file
atomically. Among normal jobs, short estimates get priority and smaller jobs can fill spare
capacity. After five minutes a waiter gets arrival-order priority. If the
oldest aged job cannot fit yet, the queue lets running jobs drain. If the
queue is idle and live resources still fall short, a job that fits can start.
An aged job blocked only on CPU gets one fresh sampling window after the
last running job leaves before backfill can start. The aged job keeps
priority when it fits.

Exclusive waiters use the same estimate and aging order. When an exclusive
waiter reaches the front, it keeps its turn while all running jobs finish.
During that drain, a non-exclusive job that fits can backfill only if its
estimate ends before the drain is expected to. A running job within its
estimate is expected to end on time. An overdue job is expected to run about
as long again as it has overrun, so a 30 minute job at 2 hours lets backfill
jobs of up to 90 minutes start. Backfill can delay the exclusive job by at most
the overrun seen so far, while the machine does not sit idle behind an
overrunning job. No other job starts while the exclusive command holds its
lease. Older records can remain in place and count as ordinary jobs. All
launchers admitting jobs must support `--exclusive` for machine exclusivity
to be guaranteed, so restart any still-waiting older launchers before using it.

## Leases and observation

The launcher forwards INT, TERM, HUP and QUIT to the child process group and
returns the child's exit code (128 plus the signal for signal exits). Use it
for foreground batch commands, including commands with redirected stdin.
The launched process group has no controlling terminal.
On background cancellation, the group has two seconds to exit before
SIGKILL. The launcher also asks systemd to kill remaining scope members
when the command exits, including workers that changed sessions.

Linux closes leases on exit. The launcher and command hold the execution lease
jointly, so a killed launcher leaves a surviving child accounted for. A wrapper
that starts a worker can preserve the descriptor identified by
`AGENT_RUN_LEASE_FD` across exec (in Python, pass it in `subprocess`'s
`pass_fds`). Keep the command in the foreground until its work is complete.
Keep the state directory and slot files in place while the queue is in use.

`--status` shows running and waiting labels, requesting PIDs, elapsed times,
reservations, directories, any exclusive job blocking admission, and detached
tickets that a re-run can still attach to. Status and the dashboard show
each job's class, protected turns and the current reason for waiting.
`--stats` reports waits by class and recorded background wait reasons,
summarizes completed wait/hold times and counts machine-exclusive completions
and nonzero exits from `telemetry.jsonl`. A launcher killed before completion
cannot write a completion event.

Telemetry is kept indefinitely. Once `telemetry.jsonl` passes 16 MiB the
launcher that crossed it renames it to `telemetry-<ns>.jsonl` and
gzip-compresses that segment to `telemetry-<ns>.jsonl.gz` (about 5× smaller),
all owner-only. `--stats`, `--suggest`, and the Analytics tab read every
segment; the Analytics tab skips segments last written before its window.
Delete old segments by hand to drop history.

## Re-attaching after a caller stops

Agent tools stop long commands: a time limit, an interrupt, or the end of a
turn can kill a launcher that is still waiting. The waiter then leaves a
detached ticket with its arrival time. Running the same command again from
the same directory re-attaches to that ticket, so the job keeps its place and
its age for aging priority. Telemetry counts the wait from the first
submission. A detached ticket never takes part in admission, so it cannot
hold up other jobs or an exclusive drain, and its command never runs unless a
caller re-attaches. Only a launcher stopped by a signal while waiting leaves a
ticket; a job that already started is not kept.

Tickets are matched by a digest of the working directory and the full
command. `--key NAME` matches by name within the directory instead, for
re-runs whose command line changes. A re-run made while the original is still
waiting queues separately and says so. Set `reattach` to `false` to
re-attach only calls that pass `--key`.

A detached ticket expires after `ticket_seconds` (1200 by default; 0 disables
tickets) of continuous internet since the later of its detach time and the
end of the last outage. Agents cannot re-run anything while their model APIs
are unreachable, so the clock stops during an outage and every ticket gets a
fresh full window when connectivity returns. While detached tickets exist, a
waiting launcher checks connectivity at most every 30 seconds in a background
thread, never under the admission lock: a verified TLS handshake with a 2
second timeout to each of `connectivity_targets` (default
`api.anthropic.com:443`, `chatgpt.com:443` and `api.openai.com:443`), online
when any succeeds. No request is sent after the handshake. The result is
shared in `network-sample.json`, kept per network namespace so a sandboxed
launcher without network cannot mark the host offline. A gap of more than
three minutes without a sample (nobody polling, or a suspend, since the clock
counts suspended time) counts as unknown and restarts every window; unknown
never expires a ticket. Set `ticket_offline_pause` to `false` to count time
whether or not the APIs are reachable (gaps still restart the window and no
probe is sent). `--status` shows whether ticket expiry is counting or paused.
Expired tickets are removed by the next admission. Launchers from before this
change delete detached tickets, so update them all to rely on it.

## Logging work outside the queue

agent-run logs heavy work that agents start outside the queue, for any
harness. While a launcher is alive it takes a turn, one process at a time,
at sampling Linux process counters once a second in a background thread.
A job counts when it uses at least 0.9 cores over a sample, or 1 GiB of
memory, summed over the processes it started. It must run under a shell (or
carry Codex's tool call id) beneath a Claude Code, Codex, Antigravity (`agy`),
Grok or T3 Code process, with no agent-run launcher among its ancestors. Harness
helpers such as MCP or language servers do not count.

Each record holds when the job started, the harness, the T3 thread id and
title (read-only from T3's database), the harness session id, the working
directory, the command shown the same sanitized way as queue records, and
its CPU and memory. Only `T3CODE_THREAD_ID`, `CLAUDE_CODE_SESSION_ID`,
`CODEX_THREAD_ID`, `CODEX_TOOL_CALL_ID` and `ANTIGRAVITY_CONVERSATION_ID`
are read from process environments. Why is best effort, up to 160 characters: the description of
the matching Bash call in a Claude Code transcript, or the assistant text
before the matching call in the Codex thread log. Antigravity and Grok keep
no readable tool-call records here, so their entries have no why. The log is
`bypasses.jsonl` in the state directory, owner-only, and kept indefinitely
in gzip-compressed `bypasses-<ns>.jsonl.gz` segments of 4 MiB each, like
telemetry. Nothing leaves the machine. View it with
`agent-run --bypasses`. Set `log_bypasses` to `false` to stop launchers
scanning.

Jobs shorter than about half a second, and work started while no launcher
is alive, are missed. For continuous coverage run `agent-run
--watch-bypasses`, for example as a user service:

```ini
# ~/.config/systemd/user/agent-run-bypasses.service
[Service]
ExecStart=%h/.local/bin/agent-run --watch-bypasses
Restart=on-failure
[Install]
WantedBy=default.target
```

## Protecting the desktop from unqueued GPU jobs

A full graphics card stalls the whole desktop, and the queue cannot hold back
a job that skips it. `agent_run_guard.py` samples free VRAM once a second.
After three samples in a row below 2 GiB, it picks the job holding the most
VRAM among those an agent's shell started outside agent-run. It leaves jobs
holding under 2 GiB alone, and never touches queued jobs, desktop apps or
work you started. It reports the job in the journal and a desktop
notification. With `--enforce` it also stops the job (SIGTERM, then SIGKILL
after five seconds). `--list` shows the current candidates.

```ini
# ~/.config/systemd/user/agent-run-guard.service
[Service]
ExecStart=/usr/bin/python3 %h/code/tools/raistack/tools/agent-run/agent_run_guard.py --enforce
Restart=on-failure
[Install]
WantedBy=default.target
```

## Usage feedback

Read the stderr feedback after each run. Use `--suggest --label "Build"`
before a repeat job, carry the measured figures into its next request, and note
them in the task status or brief. Add `-- make test` to select a specific command
shape for that label. Otherwise lookup uses the most recent successful shape.
Shapes use the same sanitized command display as the dashboard. Use distinct
labels for commands that share a display but have different resource needs.
Suggestions are advisory and never applied automatically.

Wall time covers the foreground command. Average cores are kernel-reported CPU
time divided by wall time, including descendants their parents waited for. The
runner samples the process tree every 0.5 seconds for CPU and summed RSS peaks.
The average is a floor for peak cores, and the kernel's largest single-process
RSS is a floor for peak RSS. RSS can count shared pages more than once. Short
forks and spikes between samples can escape the sampled peaks, and detached,
unobserved children and background work after command exit may be missed.
For GPU reservations or exclusivity flags, per-client DRM fdinfo provides peak
resident VRAM on the queue's configured GPU where the driver exposes it.
Shared DRM descriptors count once. Suggestions retain the original VRAM
reservation when there is no positive VRAM measurement.

`--suggest` takes the largest measurements per resource from the last five
successful runs for the selected label and shape. CPU rounds up from the
reported tenth of a core to a whole core, with a minimum of one. RSS and
measured VRAM get 15% headroom rounded up to 64 MiB. Wall time gets 20% headroom
rounded up to a second below a minute, or to the next minute otherwise.
The feedback flags measured over-use first. `--stats` counts runs per label that
exceeded any reservation, and runs that asked for more than the suggested
reservation on any resource. Older records still count in the completion
totals.

## Dashboard

Run `agent-run --dashboard` and open `http://127.0.0.1:8767/`. Use
`agent-run --dashboard --port 8770` to choose another port, or use port
`0` to have Linux pick a free port and open the URL printed by the command.
Stop the server with Ctrl-C. The page and its `/api/status` JSON endpoint
are available only on IPv4 loopback.

The page refreshes every two seconds. It shows the configured budget,
desktop reserves, busy CPU cores, Linux load and available memory, active reservations,
running leases with process ancestry, waiters with observed admission
reasons, recent completion timings and measured usage, and processes outside agent-run ranked
by sampled CPU and resident memory. Consecutive waiters with the same
label, command, directory, reservation and admission reason are folded
into one row with a count. A job's launching agent is the first
recognised agent process in its ancestry; the full ancestry is in the
tooltip. CPU is measured over consecutive
samples, with 100% equal to one logical core. The queue view is a lock-free
snapshot, so entries and reasons can change between refreshes. The dashboard
reads existing files and Linux counters without creating state, taking queue
locks, or removing stale records.

Recent completions compare measured CPU, RSS, runtime, and available VRAM
with the requests and show suggested flags for each measured run. The
Analytics tab (`http://127.0.0.1:8767/#analytics`) is for finding
bottlenecks and checking how agents use the queue. It reads the whole
completion log (up to its latest 64 MiB), `bypasses.jsonl`, T3's thread table
read-only, and the transcript audit below, and filters by time range, label,
and grouping by label or command. Each view ends with a finding that names
the action its numbers point to:

- Data coverage: the share of completions with measured usage, a known agent,
  and recorded wait reasons. Treat views built on low coverage with care.
- Why jobs waited: total wait split by blocking cause (CPU or memory
  reservations, live load, GPU, exclusive jobs, queue order, slots). A
  launcher records its own reason every poll in `wait_reasons`; time spent
  under combined reasons is split equally, and wait from older launchers is
  shown as unrecorded.
- Reserved and used cores over time against the core budget, and jobs
  waiting over time.
- Reserved above peak: core-hours reserved above each run's own measured
  peak, by group, with suggested flags.
- Where the wait went: wait percentiles, failures, and core-hours per label
  or command, sortable.
- Agents: per T3 thread or harness session, runs, heavy commands run
  outside the queue, failures (third and later consecutive failures of the
  same job in the same directory count as repeats), reserved core-hours, and
  median measured-to-requested ratios for cores, memory, and runtime.
- A UTC heatmap of mean wait by completion time.

New launchers stamp completions with `agent`: the harness (the nearest
ancestor process named like one), `T3CODE_THREAD_ID`, and the harness session
id from the launcher's environment. Set `log_agents` to `false` to stop
recording them. Older completions are attributed to a T3 thread only when
their directory is inside a worktree that exactly one thread owned; a
project's own checkout is shared, so jobs run there stay unattributed.

`agent-run --audit-transcripts` scans the last 30 days of Claude Code and
Codex transcripts for build, test, and media commands, counts how many went
through agent-run and how many of those gave `--cores`, `--mem`, and `--est`,
and writes an owner-only `transcript-audit.json` summary with sanitized
command shapes. The Analytics tab shows the latest summary. Run it through the
queue; it reads many gigabytes of transcripts.

A single `javac`, `java -jar`, or `ffmpeg` call that the transcript shows
finishing within 30 seconds counts as a short exempt run, not unqueued work.
A call that also runs other heavy steps is not exempt. Exemptable calls that
ran longer, or in the background where the transcript cannot time them, count
as unqueued and as overruns. The Short-run exemption panel lists exempt runs
and overruns by week, with the commands that overran most, so a rising
overrun share shows when to narrow the exemption.

Running agent-run jobs show CPU cores used since the previous refresh and
current summed process-tree RSS alongside their reservations. CPU needs two
samples, and short-lived workers can finish between samples. RSS may count
shared pages more than once.

New leases store a display command with the executable basename and
recognized build operations. Other arguments are represented by an ellipsis
so arbitrary argument values stay out of leases, telemetry, and the page.
Older leases can recover a display command from the live holder when Linux
exposes it. Process ancestry uses process names and PIDs. Environment values
are never read. Keep labels and working-directory names suitable for local
display, since they are included in queue and telemetry metadata.

To include OpenGGF-style Maven queues, add an optional `maven_repos` list to
the existing `config.json` alongside any resource limits:

```json
{
  "maven_repos": ["/absolute/path/to/repository"]
}
```

Use absolute paths to repositories or linked worktrees. The adapter reads
running leases and waiting requests from the shared Git directory, including
fresh admission reasons published by the Maven scheduler. Maven queue
records are displayed independently of agent-run accounting.

## Tests

```sh
python3 -m unittest -v
```

The suite uses independent working directories, real flock leases and tiny
Python children. Host counter samples are simulated for repeatable admission
tests.

To compare policies, run `python3 replay.py STATE_DIR START` from this
directory. Supply a directory of telemetry segments and the first Unix
second of a six-hour window. It reads the priority settings, runs the
selector with the original arrivals alone, then adds five agents (change
with `--agents`, default seed 47) at normal and at background priority.
Each asks for one job, waits for it, thinks for one to seven minutes and
asks for the next. It prints counts and wait times only, the recorded ones
first. The model holds measured durations and average CPU constant, with a
32-core, 30 GiB machine and 16 GiB GPU. Choose `--fill` (the typical share
of its peak memory a job holds) and `--outside` (GiB in use outside the
queue) so that the run without extra jobs comes close to the recorded
waits. It models scheduling, without predicting the effect of CPU or disk
contention on runtime.
