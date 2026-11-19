<div align="center">

# Tenacity

### Your agent will crash. Its work won't.

A durable execution engine for long-running AI-agent workflows, written from scratch in Go.

![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)
![Release v0.11.0](https://img.shields.io/badge/release-v0.11.0-2747D9)
![Storage](https://img.shields.io/badge/storage-SQLite%20%7C%20Postgres-4B5563)
![Crash tests](https://img.shields.io/badge/crash%20tests-0%20duplicate%20effects-11804C)

<img src="docs/img/site-demo.png" alt="The Tenacity product page: a live console where the worker has just been killed while the agent writes its report; the event log shows the crash and the ledger compares Tenacity with a plain script" width="920">

<sub>The product page's live demo: kill the worker, the server or the database and watch the run recover. Source in the private <code>tenacity-site</code> repo.</sub>

</div>

---

An AI agent is a long program with expensive, slow and flaky steps: model calls that cost
money, tools behind rate limits, a human who takes hours to approve. If the process dies
halfway, you either pay for every model call again or resume blindly and send the email
twice.

Tenacity fixes that. **Workflow code is ordinary Go.** Every decision it makes is recorded
in an append-only event log, and a crashed workflow resumes on any worker by
deterministically replaying that log. Finished steps return their recorded results, side
effects carry idempotency keys, and leases with fencing tokens stop a late worker from
overwriting a newer one.

<table>
<tr>
<td width="33%" valign="top">

**🧾 Log first**<br>
Each step is committed to the run's event log before anything acts on it.

</td>
<td width="33%" valign="top">

**🔁 Replay, don't restart**<br>
A new worker replays the log in under a millisecond. Code that no longer matches its history is stopped with a diff.

</td>
<td width="33%" valign="top">

**🔑 Effects happen once**<br>
Each activity gets a key that stays the same on every retry, for payment and email APIs to deduplicate on.

</td>
</tr>
<tr>
<td valign="top">

**🎟️ Fenced leases**<br>
Lease tokens only go up, even across database crashes. Stale workers are turned away.

</td>
<td valign="top">

**⏳ Durable waits**<br>
Timers and signals survive every restart, so a run can wait three days for a human.

</td>
<td valign="top">

**💸 Crash-safe budgets**<br>
Token and dollar limits reserve before each model call and settle after it.

</td>
</tr>
</table>

## Architecture

```mermaid
flowchart LR
  subgraph clients["Clients"]
    CLI["tenacity CLI"]
    SDK["sdk/client"]
  end

  subgraph workers["Workers · your Go code"]
    WF["Workflow code<br/>deterministic replay<br/>sticky cache"]
    ACT["Activities<br/>model calls · tools · payments<br/>heartbeats · retries"]
  end

  subgraph server["Tenacity server"]
    API["HTTP/JSON API"]
    HIST["History service<br/>event log · leases<br/>fencing tokens"]
    MATCH["Matching<br/>fair dispatch across tenants"]
    TIME["Durable timers<br/>and signals"]
    GC["Group commit<br/>one flush per batch"]
  end

  subgraph store["Storage · one writer per shard"]
    SQL[("SQLite<br/>one file per shard")]
    PG[("Postgres<br/>one schema per shard")]
  end

  RAFT["Cluster mode<br/>own Raft · shard ownership<br/>epochs fence every write"]

  CLI --> API
  SDK --> API
  WF <-->|poll · complete| API
  ACT <-->|poll · heartbeat · complete| API
  API --> HIST
  HIST --> MATCH
  HIST --> TIME
  HIST --> GC
  GC --> SQL
  GC --> PG
  RAFT -.->|who owns which shard| HIST
```

### What happens when a worker dies mid-step

```mermaid
sequenceDiagram
  autonumber
  participant W1 as Worker w1
  participant S as Server
  participant DB as Store
  participant W2 as Worker w2

  W1->>S: poll
  S->>DB: ActivityStarted · attempt 1 · lease b1·3
  S-->>W1: task + lease token
  Note over W1: SIGKILL while writing the report
  S->>DB: ActivityTimedOut · no heartbeat
  W2->>S: poll
  S-->>W2: history (only new events if w2 has the run cached)
  Note over W2: replays the log: finished steps return<br/>their recorded results, nothing is re-run
  S->>DB: ActivityStarted · attempt 2 · lease b1·4
  W2->>S: complete with lease b1·4
  S->>DB: ActivityCompleted
  Note over W1,S: had w1 only been paused, its late completion<br/>with lease b1·3 would be rejected as stale
```

## Proof

Every number is recorded in [docs/EVIDENCE.md](docs/EVIDENCE.md) with its date, commit,
hardware, command and raw output. All of them come from one Windows laptop.

| | Result | Evidence |
|---|---|---|
| **Crash tests on Postgres** | 396 server kills and 29 SIGKILLs of Postgres itself mid-run: **0 duplicate or missing effects out of 18,000** | E29 |
| **1,000-agent acceptance gate** | Workers killed every second: 34,308 model calls, **each billed exactly once**; every run completed | E23 |
| **Recovery of a killed model call** | ~60 s → **8–9 s** with streamed calls and heartbeats | E24, E27 |
| **History sent per workflow task** | up to 298 events → **3** with sticky caches (200-step run) | E28 |
| **Starts per second, 64 clients, full durability** | 389 → **2,299** with group commit | E25 |
| **Postgres next to SQLite** (same VM, same disk) | starts from 16 clients: **1,076/s** vs 620/s | E29 |
| **Raft and ownership simulation** | 10,000 seeds per profile, 0 safety violations; 9 of 9 planted bugs caught | E12–E20 |

Start with **[docs/WRITEUP.md](docs/WRITEUP.md)** for the story.
[docs/DESIGN.md](docs/DESIGN.md) has the plan and milestones (M1–M11),
[docs/ADR/](docs/ADR/) the 24 design decisions.

<details>
<summary><b>Milestones</b></summary>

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

</details>

## Quick start

```bash
go build -o bin/tenacity ./cmd/tenacity
./bin/tenacity server -data-dir tenacity-data -shards 4   # terminal 1 (shard count fixed at creation)
./bin/tenacity worker                                     # terminal 2
./bin/tenacity start -type Greeting -input '"Ada"' -wait
./bin/tenacity start -type Flaky -id f1 -input '{"fail_times":2}' -wait
./bin/tenacity history f1
./bin/tenacity list
```

The server batches concurrent commits on each shard into one fsync (group commit,
[ADR-0020](docs/ADR/0020-group-commit.md)); `-group-commit=false` turns it off. On one disk,
fewer shards give bigger batches: 2 shards beat 8 in E25. Leases and heartbeats commit
without fsync ([ADR-0021](docs/ADR/0021-relaxed-lease-commits.md)): they survive process
crashes but not power loss, which only means a task is leased again; `-relaxed-leases=false`
turns that off.

Workers keep running workflows in memory between tasks (sticky caches,
[ADR-0023](docs/ADR/0023-sticky-workflow-caches.md)). The server then sends a worker only the
new events of runs it holds, not the whole history. `worker.Options.StickyCacheSize` sets
the size (default 1,000 runs; negative turns it off). A cached run keeps the code it
started with until the worker restarts, so deploy by restarting workers.

## Writing a workflow

```go
func Greeting(ctx workflow.Context, name string) (string, error) {
	var g string
	if err := workflow.ExecuteActivity(ctx, "Greet", name).Get(ctx, &g); err != nil {
		return "", err
	}
	return g, nil
}

w := worker.New(client.New("http://127.0.0.1:7233"), worker.Options{TaskQueue: "default"})
worker.RegisterWorkflow(w, "Greeting", Greeting)
worker.RegisterActivity(w, "Greet", func(ctx context.Context, name string) (string, error) {
	key := activity.GetInfo(ctx).IdempotencyKey // same on every retry; pass it to side-effecting APIs
	_ = key
	return "Hello, " + name, nil
})
_ = w.Run(ctx)
```

Rules for workflow code: use `workflow.Go`, `workflow.NewFuture` and `workflow.Now` instead
of `go`, channels and `time.Now`, and do all I/O in activities. If replayed code diverges
from history, the workflow task fails with a diff and the run stays blocked (never silently
corrupted):

```
non-determinism in run b8bf98... at workflow task 1, seq=1: activity name differs
  history : ActivityScheduled seq=1 name="StepV1" input_sha=74234e98afe7  (event 3)
  replayed: ActivityScheduled seq=1 name="StepV2" input_sha=74234e98afe7
```

## Checks (run separately)

```bash
gofmt -l .
go vet ./...
staticcheck ./...
go test -count=1 ./internal/... ./sdk/...                  # unit
go test -count=1 ./test/integration/...                    # HTTP end-to-end
go test -count=1 ./test/property/ -rapid.checks=2000 -rapid.seed=20261117   # property, ~70s
go test -count=1 ./test/chaos/                             # crash harness + negative control, ~30s
go test -run '^$' -bench . -benchmem -count=5 ./sdk/workflow/ ./internal/server/
```

## Timers, signals, human approval

```go
// Wait up to 3 days for a human; the wait survives worker and server restarts.
ch := workflow.GetSignalChannel(ctx, "approve")
approved, err := workflow.AwaitWithTimeout(ctx, 72*time.Hour, func() bool { return ch.Len() > 0 })
```

```bash
./bin/tenacity signal <workflow-id> -name approve -input '"ada"'
```

## Crash test

One command starts 500 agent workflows on 4 shards and runs this fault mix:

- 4 worker processes kept alive, one killed about every second;
- crash hooks, including after a side effect but before its result is recorded;
- the **server** hard-killed about every 5 s and restarted on the same data;
- workflows that sleep on durable timers and wait for approval signals.

It then checks that every workflow completed, every side effect was applied exactly once
(and a charge only if approved), and every history passes the invariant and replay checks:

```bash
go build -o bin/chaos ./cmd/chaos
./bin/chaos -workflows 500 -workers 4 -kill-every 1s -server-kill-every 5s -sleep-max 2s -approval-timeout 60s -seed 1
./bin/chaos ... -no-dedup                                     # negative control: must FAIL
./bin/tenacity verify -data-dir <dir>/data -quiescent         # re-check any data dir offline
```

## Cluster mode (M4)

Several server processes can serve one data directory. Shard ownership is decided through
a Raft group that the nodes run among themselves; every shard write is fenced by an
epoch, and a dead node's shards move to the survivors
([ADR-0013](docs/ADR/0013-shard-ownership-fencing-epochs.md),
[ADR-0014](docs/ADR/0014-cluster-mode-shared-storage.md)). One machine / shared storage
only.

```bash
P=1=127.0.0.1:7201,2=127.0.0.1:7202,3=127.0.0.1:7203
./bin/tenacity server -node-id 1 -peers $P -data-dir data -shards 4   # likewise -node-id 2, 3
./bin/tenacity worker -server http://127.0.0.1:7201,http://127.0.0.1:7202,http://127.0.0.1:7203
TENACITY_SERVER=http://127.0.0.1:7202 ./bin/tenacity start -type Greeting -input '"Ada"' -wait
./bin/chaos -cluster-nodes 3 -server-kill-every 3s -server-down 2s ...   # kill real nodes
```

The Raft and metadata layers are tested by deterministic simulation (seeded, 10k-seed
swarms, planted-bug mutation checks, a linearizability checker):
`go run ./cmd/raftsim -seeds 1000` (add `-kv` or `-own` for the KV and ownership layers).

Other benchmarks: `go run ./cmd/fairbench` (tenant fairness, FIFO vs fair) and
`go run ./cmd/timerbench -pending 1000000` (timer firing with 1M pending). Measured results
are in [docs/EVIDENCE.md](docs/EVIDENCE.md) (M2: E6–E7, M3: E9–E11).

## Postgres (M11)

The server can keep its shards in Postgres instead of SQLite files: one schema per
shard, one writer connection per shard, the same transactions
([ADR-0024](docs/ADR/0024-postgres-backend.md)). The connection string is read from
`-postgres` or `$TENACITY_POSTGRES` and is never logged.

```bash
scripts/pg-dev.sh                                  # local Postgres 17 in Docker, 127.0.0.1:55432
export TENACITY_POSTGRES='postgres://tenacity@127.0.0.1:55432/tenacity?sslmode=disable'
./bin/tenacity server -shards 4 -pg-namespace dev   # tables in schemas dev_s0000..dev_s0003
./bin/chaos -workflows 500 -server-kill-every 5s           # -postgres defaults to $TENACITY_POSTGRES
TENACITY_TEST_POSTGRES="$TENACITY_POSTGRES" go test ./internal/store
TENACITY_TEST_POSTGRES="$TENACITY_POSTGRES" TENACITY_TEST_BACKEND=postgres go test ./test/integration
```

Cluster mode runs on SQLite only for now. Results: [E29](docs/EVIDENCE.md).

## Agent layer (M5) and acceptance gate (M6)

`sdk/agent` runs LLM calls as activities, with token and dollar budgets that survive
crashes. A budget reserves before each call and settles after it, and keeps the
reservation when a crash makes the outcome unknown. Human approval works through signals
and durable timers. There is a replay debugger, and OpenTelemetry traces are computed
from history ([ADR-0017](docs/ADR/0017-agent-layer.md),
[ADR-0018](docs/ADR/0018-traces-from-history.md)). `examples/research` is a research agent
built on it, and runs on OpenRouter models or offline.

```bash
./bin/research-agent worker -fake                     # or with $OPENROUTER_API_KEY for a real model
./bin/research-agent run -q "How does Raft handle leader failure?" -model fake -micro-usd 0 -wait
./bin/tenacity approve <id> -id publish               # the run waits for this
./bin/research-agent replay <id>                      # replay debugger; -check as a deploy gate
./bin/tenacity trace <id>                             # span tree / OTLP JSON
```

```bash
./bin/bench -scenario all -out bench.json                                    # engine benchmarks (E22)
./bin/agentgate -workflows 1000 -workers 4 -kill-every 1s -seed 1            # acceptance gate (E23), 0 model calls
./bin/research-agent drill -fake -phase synth -q "..." -dir /tmp/drill       # phased kill (E24 used a real model)
```

The gate runs the agent through the real provider client against a fake model server
while it kills workers. It checks that no run is lost, that no model call is billed
twice, that the budget ledger never under-counts, and that the report is published
exactly once if and only if it was approved ([ADR-0019](docs/ADR/0019-agent-acceptance-gate.md)).
Model calls stream and heartbeat ([ADR-0022](docs/ADR/0022-streaming-and-llm-heartbeats.md)). A killed
worker's call is retried after `-llm-heartbeat` (10 s), and a call whose stream goes quiet
is aborted after `-stall-timeout` (30 s). The gate injects such stalls with `-p-stall`.

## Layout

| Path | What |
|---|---|
| `api/` | wire types: events, commands, requests |
| `internal/store/` | `Store` interface; SQLite (pure Go, one file per shard) and Postgres (one schema per shard) |
| `internal/server/` | history service, leases, retries, reaper, timer loops, signals, HTTP |
| `internal/matching/` | in-memory dispatch index, weighted round-robin across tenants |
| `internal/verify/` | offline invariant checker (`tenacity verify`) |
| `internal/effector/`, `internal/chaosapp/`, `cmd/chaos/` | mock side-effect ledger, chaos workflow, crash harness |
| `cmd/fairbench/`, `cmd/timerbench/` | fairness and timer benchmarks |
| `cmd/bench/` | engine benchmarks: starts/s, dispatch latency, end-to-end, shard scaling |
| `sdk/agent/`, `sdk/agent/openrouter/` | LLM activities, budgets, approval, trace enrichment; OpenAI-compatible provider |
| `sdk/debugger/`, `sdk/tracing/` | replay debugger, OpenTelemetry traces from history |
| `examples/research/`, `cmd/research-agent/` | research agent demo; `drill` fault drills |
| `cmd/agentgate/` | 1,000-workflow agent acceptance gate |
| `internal/raft/`, `internal/raftsim/`, `cmd/raftsim/` | Raft as a pure state machine; deterministic simulator and swarm runner |
| `internal/kv/`, `internal/kvsim/`, `internal/linz/` | metadata KV with client sessions; simulated workload; linearizability checker |
| `internal/ownership/`, `internal/meta/`, `internal/cluster/` | shard ownership (CAS + fencing epochs) and its controller; real Raft node over HTTP; one cluster node wired together |
| `sdk/workflow/` | coroutine dispatcher, replay engine, non-determinism detection |
| `sdk/worker/`, `sdk/activity/`, `sdk/client/` | worker runtime, activity API, HTTP client |
| `cmd/tenacity/` | CLI |
| `examples/` | demo workflows |
| `test/integration/`, `test/property/`, `test/chaos/` | end-to-end, property-based and crash tests |
