<div align="center">

# Tenacity

### Your agent will crash. Its work won't.

A durable execution engine for long-running AI-agent workflows, written from scratch in Go,
with Go and TypeScript SDKs.

![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)
![SDKs](https://img.shields.io/badge/SDKs-Go%20%7C%20TypeScript-3178C6)
![Release v0.11.0](https://img.shields.io/badge/release-v0.11.0-2747D9)
![Storage](https://img.shields.io/badge/storage-SQLite%20%7C%20Postgres-4B5563)
![Crash tests](https://img.shields.io/badge/crash%20tests-0%20duplicate%20effects-11804C)

[Live demo](https://tenacity-rust.vercel.app) · [Write-up](docs/WRITEUP.md) · [Evidence](docs/EVIDENCE.md) · [Guide](docs/GUIDE.md) · [Contributing](CONTRIBUTING.md)

<img src="docs/img/site-demo.png" alt="The Tenacity product page: a live console where the worker has just been killed while the agent writes its report; the event log shows the crash and the ledger compares Tenacity with a plain script" width="820">

<sub>The product page's live demo: kill the worker, the server or the database and watch the run recover.</sub>

</div>

---

An AI agent is a long program with expensive, slow and flaky steps: model calls that cost
money, tools behind rate limits, a human who takes hours to approve. If the process dies
halfway, you either pay for every model call again or resume blindly and send the email
twice.

With Tenacity, **workflow code is ordinary Go or TypeScript.** Every decision it makes is
recorded in an append-only event log, and a crashed workflow resumes on any worker by
deterministically replaying that log. Finished steps return their recorded results, side
effects carry idempotency keys, and leases with fencing tokens stop a late worker from
overwriting a newer one.

## Results

Every number is recorded in [docs/EVIDENCE.md](docs/EVIDENCE.md) with its date, commit,
hardware, command and raw output. All of them come from one Windows laptop.

| | Result | Evidence |
|---|---|---|
| **Crash tests on Postgres** | 396 server kills and 29 SIGKILLs of Postgres itself mid-run: **0 duplicate or missing effects out of 18,000** | E29 |
| **1,000-agent acceptance gate**, 3 seeds | Workers killed every second: 34,308 model calls, **each billed exactly once**; every run completed | E23 |
| **Recovery of a killed model call** | ~60 s → **8–9 s** with streamed calls and heartbeats | E24, E27 |
| **History sent per workflow task** | up to 298 events → **3** with sticky caches (200-step run) | E28 |
| **Starts per second, 64 clients, full durability** | 389 → **2,299** with group commit | E25 |
| **Postgres next to SQLite** (same VM, same disk) | starts from 16 clients: **1,076/s** vs 620/s | E29 |
| **Raft and ownership simulation** | 10,000 seeds per profile, 0 safety violations; 9 of 9 planted bugs caught | E12–E20 |
| **Go and TypeScript SDKs** | 24 recorded runs (12 from each SDK's worker) replay task by task in both SDKs | E36 |

## What it does

<table>
<tr>
<td width="33%" valign="top">

**Log first**<br>
Each step is committed to the run's event log before anything acts on it.

</td>
<td width="33%" valign="top">

**Replay from the log**<br>
A new worker replays a 300-event history in about 0.5 ms (E4). Code that no longer matches its history is stopped with a diff.

</td>
<td width="33%" valign="top">

**Effects happen once**<br>
Each activity gets a key that stays the same on every retry, for payment and email APIs to deduplicate on.

</td>
</tr>
<tr>
<td valign="top">

**Fenced leases**<br>
Lease tokens only go up, even across database crashes. Stale workers are turned away.

</td>
<td valign="top">

**Durable waits**<br>
Timers and signals survive every restart, so a run can wait three days for a human.

</td>
<td valign="top">

**Crash-safe budgets**<br>
Token and dollar limits reserve before each model call and settle after it.

</td>
</tr>
</table>

It also has child workflows, continue-as-new, cron schedules, workflow versioning, cancel
and terminate, Claude and OpenAI providers with a durable tool loop and MCP tools,
Prometheus metrics, OpenTelemetry traces and a web console.

## Architecture

Clients and workers talk HTTP/JSON to the server, which keeps each shard's event log in
SQLite or Postgres. In cluster mode, a Raft group decides which server owns each shard.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/arch-dark.png">
  <img src="docs/img/arch-light.png" alt="Architecture: clients and workers talk HTTP/JSON to the Tenacity server (history service with event log, leases and fencing tokens; matching; timers and signals; group commit over 4 shards), which stores each shard in SQLite or Postgres; in cluster mode a Raft group decides which server owns each shard" width="100%">
</picture>

When a worker dies mid-step, its lease expires, a second worker replays the log and runs
the step again with a higher lease token and the same idempotency key:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/crash-dark.png">
  <img src="docs/img/crash-light.png" alt="Timeline: worker w1 runs attempt 1 with lease b1·3 and is SIGKILLed; with no heartbeats the log records ActivityTimedOut; worker w2 replays 10 events in under a millisecond, starts attempt 2 with lease b1·4 and the same idempotency key, and the log records ActivityCompleted" width="100%">
</picture>

## The code

A workflow in Go, and the same workflow in TypeScript. A Go worker and a TypeScript worker
can serve the same queue, because each SDK replays the other's histories (ADR-0031).

```go
func Greeting(ctx workflow.Context, name string) (string, error) {
	var g string
	err := workflow.ExecuteActivity(ctx, "Greet", name).Get(ctx, &g)
	return g, err
}
```

```ts
const Greeting: WorkflowFn<string, string> = async (ctx, name) =>
  ctx.executeActivity<string>("Greet", name);
```

If a deploy changes code that open runs depend on, the run stops with a diff instead of
being silently corrupted:

```
non-determinism in run b8bf98... at workflow task 1, seq=1: activity name differs
  history : ActivityScheduled seq=1 name="StepV1" input_sha=74234e98afe7  (event 3)
  replayed: ActivityScheduled seq=1 name="StepV2" input_sha=74234e98afe7
```

The web console, built into the server binary, shows each run's timeline and the steps
waiting for a human:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/console-run-dark.png">
  <img src="docs/img/console-run-light.png" alt="The console's run page: a research agent's timeline of model calls and tool calls, 11 calls and 2,385 input tokens, and a publish step waiting for approval with Approve and Reject buttons" width="820">
</picture>

## Read more

* [docs/WRITEUP.md](docs/WRITEUP.md): the story, the bugs the tests found, and what it
  does not do.
* [docs/GUIDE.md](docs/GUIDE.md): workflow code, versioning, child workflows, schedules,
  cancellation, agents and tools.
* [sdk-ts/README.md](sdk-ts/README.md): the TypeScript SDK.
* [docs/DESIGN.md](docs/DESIGN.md): the plan and milestones; [docs/ADR/](docs/ADR/): the
  31 design decisions.

<details>
<summary><b>Milestones (M1–M18)</b></summary>

| | Milestone | Highlights |
|---|---|---|
| M1 | Single-node engine | event log, deterministic replay, leases, retries |
| M2 | Crash safety | crash harness, idempotency keys, effect ledger |
| M3 | Sharding and timers | shards, fair dispatch, durable timers and signals |
| M4 | Raft and cluster mode | own Raft, deterministic simulator, ownership with fencing |
| M5 | Agent layer | model calls, budgets, approval, replay debugger, traces |
| M6 | Benchmarks and gate | 1,000-agent acceptance gate, real-model drills |
| M7 | Group commit | one fsync for many transactions |
| M8 | Fewer fsyncs | leases commit without fsync; tokens never repeat |
| M9 | Streaming and heartbeats | killed model calls recover in 8–9 s |
| M10 | Sticky caches | 3 events per task instead of up to 300 |
| M11 | Postgres backend | crash-tested with the database killed 29 times |
| M12 | Ship it | API keys, TLS, `tenacity dev`, Docker image and compose, CI and releases |
| M13 | Web console | runs, timelines, approvals and system views in the browser |
| M14 | Workflow versioning | `GetVersion`: change workflow code while old runs are open |
| M15 | Providers and tools | Claude and OpenAI providers, durable tool loop, MCP servers as tools |
| M16 | Operations | cancel and terminate, retention, Prometheus metrics, live OpenTelemetry export |
| M17 | Composition | child workflows across shards, continue-as-new, cron and interval schedules |
| M18 | TypeScript SDK | workers, clients and workflows in TypeScript; histories interchangeable with Go, checked on recorded runs |

</details>

## Try it

```bash
tenacity dev                                        # a local server and a worker with the example workflows
tenacity start -type Greeting -input '"Ada"' -wait
```

Install, setup and development: see [CONTRIBUTING.md](CONTRIBUTING.md).
