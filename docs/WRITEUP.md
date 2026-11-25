# Tenacity: a durable execution engine for AI agents, from scratch

This is the project write-up. Every number below is copied from
[EVIDENCE.md](EVIDENCE.md), and each one names the entry it comes from. The design lives
in [DESIGN.md](DESIGN.md), and the decisions in [ADR/](ADR/).

## The problem

An AI agent is a long program with expensive, slow and flaky steps. Model calls cost
money and time, tools hit rate-limited APIs, and a human may take hours to approve
something. If the process running it dies halfway, the usual outcomes are bad:
* start over and pay for every model call again;
* or resume blindly and send the email twice.

Durable execution engines (Temporal, Restate, Inngest) solve this for business
workflows. I wanted to understand that machinery from the inside, so I built one
without using any of them. Then I pushed it at the agent case: budgets that survive
crashes, human approval as a durable wait, and proof that a model call is never
silently repeated.

## What it is

* **Workflows are ordinary Go.**
  * Each decision the code makes (schedule an activity, start a timer, complete) is
    appended to a per-workflow event log in SQLite.
  * After a crash, any worker rebuilds the state by **replaying** the code against the
    log. A cooperative coroutine scheduler makes replay deterministic.
  * Non-determinism (code that no longer matches its history) is detected rather than
    silently diverging. (M1, ADR-0001–0004)
* **Activities** (the side-effecting steps) run under leases with fencing tokens,
  heartbeats and retries. Each one carries a stable idempotency key, derived from
  history, for external systems to deduplicate on. (M1–M2)
* **Scale-out on one machine:**
  * a fixed number of shards, one SQLite file each;
  * weighted round-robin dispatch across tenants;
  * durable timers and signals. (M3)
* **A cluster mode:**
  * shard ownership is decided by **my own Raft implementation**, written as a pure
    state machine and tested by deterministic simulation;
  * every shard write is fenced by an ownership epoch, so a deposed node cannot corrupt
    data. (M4, ADR-0011–0016)
* **An agent layer** (`sdk/agent`, M5, ADR-0017/0018):
  * LLM calls run as activities, with token and dollar budgets derived from history.
    The budget reserves an upper bound before a call and settles the actual usage
    after it. If a crash makes the outcome unknown, it keeps the reservation.
  * Human approval works through signals and durable timers.
  * A replay debugger doubles as a deploy gate.
  * OpenTelemetry GenAI traces are computed from history.
  * A research agent (plan → parallel Wikipedia tool loops → cited report → approval →
    publish) runs on a real model through OpenRouter.
* **A TypeScript SDK** (`sdk-ts/`, M18, ADR-0031) with no dependencies.
  * Workflows are `async` functions. The runtime settles each promise in history order,
    so replay is deterministic without threads.
  * Histories recorded from live runs of the Go and TypeScript workers are replayed task
    by task by both SDKs, so either worker can serve the same queue. (E36)

## How I tested it

I tested it with fault injection everywhere, and with numbers I could reproduce:

* **Property-based testing** of replay and leases against the real server: 2,000 random
  fault schedules. (E2, E5)
* **Crash harnesses** that hard-kill worker processes, the server and cluster nodes,
  including right after a side effect but before it is recorded.
  * Effects are checked against an external effect ledger, with a negative control
    (dedup off) that must fail.
  * 3 × 500 workflows, 261 worker deaths: 0 duplicate and 0 missing effects out of
    3,000, while the no-dedup control produced 47 duplicates. (E6)
  * Sharded runs: 17 server kills plus worker kills, 0 duplicate and 0 missing effects
    out of 3,000. (E9)
  * 3-node cluster: 64 node kills and 570 worker deaths, 0 duplicate and 0 missing out
    of 5,978. (E18)
* **Deterministic simulation** of Raft, the metadata KV and shard ownership:
  * 10,000 seeds per profile, 0 safety violations;
  * a linearizability checker;
  * planted-bug mutation checks: 9 of 9 caught. (E12–E17, E20)
* **The M6 acceptance gate** (E23, ADR-0019): 1,000 research-agent workflows per seed
  run through the real OpenRouter provider code against a fake OpenAI-compatible server,
  while workers are killed about once a second and crash themselves at the worst points.
  Over 3 seeds (3,000 runs, 842 worker deaths, 34,308 billed LLM calls):
  * **every run completed;**
  * **every LLM call was billed exactly once**: no idempotency key was billed twice, and
    every completed call was billed;
  * **the budget ledger never under-counted** the provider. 1,308 calls had their
    response lost to a kill, and their reservations were kept, so the ledger over-counts
    by 23%. That is the price of safety when the outcome is unknown;
  * **publish happened exactly once per approval**: 2,400 effects for 2,400 approvals,
    0 for the 600 rejections;
  * every history replayed cleanly.
* **On a real model** (E21, E24; free tier, 0 dollars): the research agent was hard-killed
  during planning, during a tool call, during synthesis, and while waiting for approval
  (worker and server both).
  * Every run finished with a cited report.
  * Each killed call left exactly one kept reservation in the ledger.
  * OpenRouter's own request counter moved +71 for 70 completed calls plus 2 calls
    killed mid-flight, consistent with no completed call being re-sent.

## What the benchmarks say (E22)

One laptop (i5-10300H, NVMe, Windows 11), localhost HTTP, `synchronous=FULL`, median of 3
runs:

* **Starts:** 280 starts/s from 1 client (p50 3.4 ms), plateauing at about 390/s from 16
  clients.
* **Activity dispatch latency:** p50 3.2 ms, p99 7.2 ms with one workflow in flight.
  Under saturation (32 in flight) it rises to p50 57 ms, p99 395 ms.
* **A 5-activity workflow end to end:** 76 ms p50 when idle. Throughput plateaus at
  about 13–15 workflows/s (65–75 activities/s) on 4 shards.
* **Shards:** 9.8 → 19.3 workflows/s from 1 to 8 shards at FULL, and 62 → 205 at
  `synchronous=NORMAL`.
* **Recovery after a worker kill:** p50 1.9–2.0 s, p99 4.2–4.7 s with a 1 s heartbeat
  timeout, over 3 × 500 workflows and 249 worker deaths, with 0 duplicate effects. Detection
  takes about 1.04 s; the rest is queueing.

The honest summary: on this machine **fsync is the cost**. The same workloads run 5
to 10× faster at NORMAL. The design spends that cost on purpose, because every step is durable
before it is acknowledged. A model call takes seconds (E24), so 7 ms of engine overhead
per step is not what limits an agent. It would matter for high-volume short workflows,
and DESIGN §11 lists what would help: batching commits across workflows, and a Postgres
backend for real multi-node storage.

**Group commit (M7, E25, ADR-0020)** did the first of those. Concurrent transactions
on a shard now share one commit and one fsync, each in its own savepoint. Same laptop,
same FULL setting, medians of 3 interleaved runs:
* **Starts from 64 clients:** 389/s → 2,299/s, p99 813 → 89 ms.
* **Workflows with 32 in flight:** 13.4/s → 56.5/s, end-to-end p99 3.8 s → 0.64 s.
* **Best shard count:** 89 workflows/s on 2 shards, against 18.9 on 8 before.
* **Low load:** unchanged, because a lone transaction commits on its own.

More shards now mean smaller batches, so on one disk 2 shards beat 8. The crash tests
passed again with it on, including 244 server kills across 3,000 workflows.

**Fewer fsyncs (M8, E26, ADR-0021).** Counting commits per operation showed that 11 of
the 23 fsyncs in a 5-activity workflow only recorded who holds a task. A lost lease is
harmless: the task is leased again. Leases and heartbeats therefore commit without
fsync:
* they still survive a process crash;
* the next durable commit makes them durable too;
* lease tokens get a per-boot floor, so a lease lost to power failure is never reissued
  with the same token.

Results on the same laptop, alternating runs:
* **One workflow at a time:** p50 fell from 83 to 50 ms, and throughput rose from 11.2 to
  17.8 workflows/s.
* **8 in flight:** throughput rose 1.9×.
* **Crash tests:** they passed again, including 265 server kills across 6,000 workflows.

The same work measured the cost of fencing: 20 µs of CPU per write transaction, less
than 2% of a durable commit.

**A Postgres backend (M11, E29, ADR-0024).** Each shard is a Postgres schema with the
same tables, written through one connection, so the service code did not change. Group
commit and relaxed commits carry over (`synchronous_commit=off` for leases). Next to the
database, in the same VM and on the same disk, Postgres matched or beat SQLite:
* **Starts from 16 clients:** 1,076/s against 620/s.
* **Workflows with 8 in flight:** 34.4/s against 20.5/s.
* **At 64 clients and 32 in flight:** equal.

From Windows, through Docker Desktop's port forward, every round trip cost 0.8 ms, and
Postgres ran at a quarter of SQLite's speed until I sent several statements per round
trip.

The crash tests pass on Postgres, including 396 server kills and 29 SIGKILLs of
Postgres itself in the middle of runs, with no duplicate or missing effects. Killing
Postgres found a bug, below.

## Bugs the testing found

These are the ones worth telling, each with its evidence entry:
* **An election livelock in my Raft**, found by the simulator. (E12)
* **A false positive in my own invariant checker.** I traced the failing seed, fixed the
  checker, and re-ran the mutation tests to show it still catches real bugs. (E17)
* **A Raft message storm.** Reply chains amplified by duplication, 200k+ messages in
  flight. Earlier runs had missed it. (E20)
* **A dying worker's cancelled poll lost a dispatch reference**, which showed up as a
  ~9 s recovery outlier. (E9)
* **A workflow-task recovery tail** turned out to be queueing, not detection. The
  diagnosis took a controlled experiment, and fixing task ordering cut the p99 from
  10.2 s to 4.1 s. (E7)
* **An idle 3-node cluster burning 2.75 cores.** The cause was per-read Raft entries and
  a synced write per commit advance; after the fix it uses 0.17 cores. (E19)
* **A real model forced three fixes** that a fake never would: mandatory reasoning
  eating the output budget, empty answers, and Wikipedia rate limits. (E21)
* **The SDK client kept 2 idle connections per server.** Under concurrency every request
  opened a new TCP connection. On Windows that exhausted the ephemeral ports and killed
  the benchmark process with thread exhaustion. A controlled A/B showed 16,376 sockets in
  TIME_WAIT before the fix and 20 after. (E22)
* **A lost database connection was reported as "internal".** Killing Postgres in the
  middle of a crash test made a start fail with `internal: conn closed`, which clients
  do not retry. Lost connections are now "unavailable" and retried. (E29)
* **A `#` in a data path truncated SQLite's file URI**, so two test databases shared
  one file. (E29)
* **The replay gate skipped earlier runs of continue-as-new chains.** `replay -check`
  fetched each listed run's history by workflow ID, which serves the latest run. So it
  replayed the last run of a chain once per run in it and never the earlier ones.
  Recording conformance fixtures for the TypeScript SDK exposed this. (E36)

## What it does not do

* **Cluster mode is one machine, shared storage.** It moves shard ownership between
  processes on SQLite files. Postgres puts the data on another machine (E29), but
  cluster mode does not run on it yet, and Postgres was only tested on the same laptop.
* **Cancel is cooperative, and activities are not told.** `tenacity cancel` (M16, E34)
  wakes the workflow with `ErrCanceled` so it can clean up; `terminate` closes the run at
  once. A model call already in flight finishes and is billed, because activities only
  stop when the run closes and their next heartbeat fails.
* **Children and schedules are single-node for now.** Child workflows cross shards through
  durable transfer tasks, and long-lived agents continue as new (M17, E35), but cluster
  mode refuses children and schedules. A parent that closes first abandons its children,
  and missed schedule fires while the server is down collapse into one.
* **Versioning is in the code, not the fleet.** `workflow.GetVersion` (M14, E32) keeps
  old runs on old branches while new runs take new code, and the replay gate counts the
  runs on each version. Old branches must stay in the code until the gate shows no
  running run needs them; there is no routing of old runs to old worker builds.
* **Sticky caches are per worker, not routed.** A worker that holds a run gets only the
  new events (E28: 3 per task instead of up to 300), but the next task goes to whichever
  worker polls first. With 4 workers on one queue, 25% of tasks were hits (E28). A
  cached run never replays, so code that is non-deterministic within one process shows
  up only after an eviction or restart; the replay gate still checks recorded histories.
* **A stalled provider is detected only by the stall timeout** (30 s by default, E27).
  A killed worker is caught by its heartbeats (8–9 s after the kill in E27). Before M9
  model calls had no heartbeat timeout, and recovery took about 60 s (E24).
* **The TypeScript SDK has no sticky cache and no sandbox.** Every workflow task
  replays the full history, and nothing stops workflow code from awaiting `fetch` or
  calling `Date.now()`. When several results land in one task, TypeScript resumes them
  in history order and Go in coroutine order, so a "first of several" race should be
  served by one SDK only. (ADR-0031, E36)
* The benchmarks are one laptop's numbers, not a capacity plan.

## Reproduce

```bash
go build -o bin/ ./cmd/...
bin/bench -scenario all -duration 10s -out bench.json          # E22, 0 model calls
bin/agentgate -workflows 1000 -workers 4 -kill-every 1s -seed 1  # E23, 0 model calls
bin/chaos -workflows 500 -workers 4 -kill-every 1s -seed 1       # recovery, effects
bin/research-agent drill -fake -phase synth -q "..." -dir /tmp/d  # rehearse a drill offline
OPENROUTER_API_KEY=... bin/research-agent drill -phase synth -q "..." -dir /tmp/d  # E24
```
