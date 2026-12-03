<div align="center">

# Tenacity

### Your agent will crash. Its work won't.

A durable execution engine for long-running AI-agent workflows, written from scratch in Go,
with Go and TypeScript SDKs.

![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)
![SDKs](https://img.shields.io/badge/SDKs-Go%20%7C%20TypeScript-3178C6)
![Storage](https://img.shields.io/badge/storage-SQLite%20%7C%20Postgres-4B5563)
![Crash tests](https://img.shields.io/badge/crash%20tests-0%20duplicate%20effects-11804C)

[Live demo](https://tenacity-rust.vercel.app) · [TypeScript SDK](sdk-ts/README.md) · [Contributing](CONTRIBUTING.md)

<a href="https://tenacity-rust.vercel.app/#demo"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/demo-dark.png">
  <img src="docs/img/demo-light.png" alt="Animation of the crash demo: a research agent's run loses its worker twice and its database once; the event log records each crash and recovery, the run completes with the card charged once, and the ledger shows a plain script would have rerun 3 model calls and charged twice" width="820">
</picture></a>

</div>

---

An AI agent is a long program with expensive, slow and flaky steps: model calls that cost
money, tools behind rate limits, a human who takes hours to approve. If the process dies
halfway, you either pay for every model call again or resume blindly and send the email
twice.

In Tenacity, workflow code is ordinary Go or TypeScript. Every decision it makes is
recorded in an append-only event log, and a crashed workflow resumes on any worker by
replaying that log. Finished steps return their recorded results, side effects carry
idempotency keys, and leases with fencing tokens stop a late worker from overwriting a
newer one.

## Results

| | Result |
|---|---|
| **Crash tests on Postgres** | 396 server kills and 29 SIGKILLs of Postgres itself mid-run: **0 duplicate or missing effects out of 18,000** |
| **1,000-agent acceptance gate**, 3 seeds | Workers killed every second: 34,308 model calls, **each billed exactly once**; every run completed |
| **Recovery of a killed model call** | ~60 s → **8–9 s** with streamed calls and heartbeats |
| **History sent per workflow task** | up to 298 events → **3** with sticky caches (200-step run) |
| **Starts per second, 64 clients, full durability** | 389 → **2,299** with group commit |
| **Postgres next to SQLite** (same VM, same disk) | starts from 16 clients: **1,076/s** vs 620/s |
| **Raft and ownership simulation** | 10,000 seeds per profile, 0 safety violations; 9 of 9 planted bugs caught |
| **Go and TypeScript SDKs** | 24 recorded runs (12 from each SDK's worker) replay task by task in both SDKs |

## Features

<table>
<tr>
<td width="33%" valign="top">

**Event log**<br>
Each step is committed to the run's event log before anything acts on it.

</td>
<td width="33%" valign="top">

**Replay**<br>
A new worker replays a 300-event history in about 0.5 ms. Code that no longer matches its history is stopped with a diff.

</td>
<td width="33%" valign="top">

**Idempotency keys**<br>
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
Timers and signals survive restarts, so a run can wait three days for a human.

</td>
<td valign="top">

**Budgets**<br>
Token and dollar limits reserve before each model call and settle after it.

</td>
</tr>
</table>

Also: child workflows, continue-as-new, cron and interval schedules, workflow versioning,
cancel and terminate, Claude and OpenAI providers with a durable tool loop and MCP tools,
Prometheus metrics, OpenTelemetry traces and a web console.

## Architecture

Clients and workers talk HTTP/JSON to the server, which keeps each shard's event log in
SQLite or Postgres. In cluster mode, a Raft group decides which server owns each shard.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/arch-dark.png">
  <img src="docs/img/arch-light.png" alt="Architecture: clients and workers talk HTTP/JSON to the Tenacity server (history service with event log, leases and fencing tokens; matching; timers and signals; group commit over 4 shards), which stores each shard in SQLite or Postgres; in cluster mode a Raft group decides which server owns each shard" width="100%">
</picture>

When a worker dies mid-step, its lease expires, and a second worker replays the log and
runs the step again with a higher lease token and the same idempotency key:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/crash-dark.png">
  <img src="docs/img/crash-light.png" alt="Timeline: worker w1 runs attempt 1 with lease b1·3 and is SIGKILLed; with no heartbeats the log records ActivityTimedOut; worker w2 replays 10 events in under a millisecond, starts attempt 2 with lease b1·4 and the same idempotency key, and the log records ActivityCompleted" width="100%">
</picture>

## Code

The same workflow in Go and in TypeScript. Each SDK replays the other's histories, so Go
and TypeScript workers can serve the same queue.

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

If a deploy changes code that open runs depend on, the run stops with a diff:

```
non-determinism in run b8bf98... at workflow task 1, seq=1: activity name differs
  history : ActivityScheduled seq=1 name="StepV1" input_sha=74234e98afe7  (event 3)
  replayed: ActivityScheduled seq=1 name="StepV2" input_sha=74234e98afe7
```

## Web console

Built into the server binary. A research agent's run, with a step waiting for approval:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/console-run-dark.png">
  <img src="docs/img/console-run-light.png" alt="The console's run page: a research agent's timeline of model calls and tool calls, 11 calls and 2,385 input tokens, and a publish step waiting for approval with Approve and Reject buttons" width="820">
</picture>

A workflow fanning out to four child workflows, served by the TypeScript worker:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/console-children-dark.png">
  <img src="docs/img/console-children-light.png" alt="Run page of a GreetAll workflow served by a TypeScript worker: four child workflows on the timeline, the event log, the combined result and links to each child run" width="820">
</picture>

Cron and interval schedules:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/console-schedules-dark.png">
  <img src="docs/img/console-schedules-light.png" alt="Schedules page: a weekday cron schedule, an hourly interval schedule and a paused weekly one, with next fire times, fire counts and Pause, Run now and Delete buttons" width="820">
</picture>

## Try it

```bash
tenacity dev                                        # a local server and a worker with the example workflows
tenacity start -type Greeting -input '"Ada"' -wait
```

Setup and development: see [CONTRIBUTING.md](CONTRIBUTING.md).
