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

<img src="docs/img/site-demo.png" alt="The Tenacity product page: a live console where the worker has just been killed while the agent writes its report; the event log shows the crash and the ledger compares Tenacity with a plain script" width="920">

<sub>The product page's live demo: kill the worker, the server or the database and watch the run recover. Source in <a href="site/"><code>site/</code></a>.</sub>

</div>

---

An AI agent is a long program with expensive, slow and flaky steps: model calls that cost
money, tools behind rate limits, a human who takes hours to approve. If the process dies
halfway, you either pay for every model call again or resume blindly and send the email
twice.

Tenacity fixes that. **Workflow code is ordinary Go or TypeScript.** Every decision it makes is recorded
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

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/arch-dark.png">
  <img src="docs/img/arch-light.png" alt="Architecture: clients and workers talk HTTP/JSON to the Tenacity server (history service with event log, leases and fencing tokens; matching; timers and signals; group commit over 4 shards), which stores each shard in SQLite or Postgres; in cluster mode a Raft group decides which server owns each shard" width="100%">
</picture>

### What happens when a worker dies mid-step

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/crash-dark.png">
  <img src="docs/img/crash-light.png" alt="Timeline: worker w1 runs attempt 1 with lease b1·3 and is SIGKILLed; with no heartbeats the log records ActivityTimedOut; worker w2 replays 10 events in under a millisecond, starts attempt 2 with lease b1·4 and the same idempotency key, and the log records ActivityCompleted" width="100%">
</picture>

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
[docs/DESIGN.md](docs/DESIGN.md) has the plan and milestones (M1–M18 done),
[docs/ADR/](docs/ADR/) the 31 design decisions.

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
| M12 | Ship it | API keys, TLS, `tenacity dev`, Docker image and compose, CI and releases |
| M13 | Web console | runs, timelines, approvals and system views in the browser |
| M14 | Workflow versioning | `GetVersion`: change workflow code while old runs are open |
| M15 | Providers and tools | Claude and OpenAI providers, durable tool loop, MCP servers as tools |
| M16 | Operations | cancel and terminate, retention, Prometheus metrics, live OpenTelemetry export |
| M17 | Composition | child workflows across shards, continue-as-new, cron and interval schedules |
| M18 | TypeScript SDK | workers, clients and workflows in TypeScript; histories interchangeable with Go, checked on recorded runs |

</details>

## Quick start

One process, nothing to configure: a local server and a worker with the example workflows.

```bash
go install github.com/kaushik-3009/tenacity/cmd/tenacity@latest   # or a binary from Releases (*)
tenacity dev                                        # terminal 1
tenacity start -type Greeting -input '"Ada"' -wait  # terminal 2
```

(*) While the repository is private, `go install` needs `GOPRIVATE=github.com/kaushik-3009/*`
and git access to it.

Your own code: copy [`examples/starter`](examples/starter/main.go), the smallest complete
program (one workflow, two activities, a worker, a client):

```bash
tenacity dev -no-worker                 # terminal 1: server only
go run ./examples/starter worker        # terminal 2: kill it mid-step and start it again
go run ./examples/starter start Ada     # terminal 3
```

With Docker, Postgres included:

```bash
docker compose up -d
tenacity start -type Greeting -input '"Ada"' -wait
```

### Running it for a team

The server refuses to listen beyond loopback without API keys
([ADR-0025](docs/ADR/0025-api-keys-tls-and-packaging.md)):

```bash
tenacity keygen -name ci -role client   > ci.key   # the hash line goes to stderr: add it to keys.txt
tenacity keygen -name w1 -role worker   > w1.key
tenacity server -addr 0.0.0.0:7233 -auth-keys keys.txt -tls-cert cert.pem -tls-key key.pem
TENACITY_API_KEY=$(cat w1.key) tenacity worker -server https://tenacity.internal:7233
```

Roles: `client` starts, signals and reads runs; `worker` polls and completes tasks;
`admin` can do everything. Keys are only ever read from `$TENACITY_API_KEY`, never from a
flag. For a private CA, point `$TENACITY_CA_FILE` at its certificate. Cluster mode does not
support keys or TLS yet; run its nodes on a private network.

### Web console

Open the server in a browser (`http://127.0.0.1:7233/`). The console comes with the
binary and uses the same API and keys as the CLI
([ADR-0026](docs/ADR/0026-web-console.md)). It shows:

* **Runs:** filter by status, search, live updates.
* **Run page:** a timeline of every step with retries and failures, the full event log,
  token usage of model calls, and the result.
* **Approvals:** runs waiting for a human say so; approve or reject with a note.
* **Stop a run:** cancel it (the workflow cleans up) or terminate it (closed at once).
* **System** (admin key): shards, commits, sticky caches, leased tasks.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/console-run-dark.png">
  <img src="docs/img/console-run-light.png" alt="The console's run page: a research agent's timeline of model calls and tool calls, 11 calls and 2,385 input tokens, and a publish step waiting for approval with Approve and Reject buttons" width="920">
</picture>

With `-auth-keys`, the console asks for a key once per tab. A `client` key can read,
approve and signal; the System page needs `admin`.

### Operating it (M16)

Stop a run in one of two ways ([ADR-0029](docs/ADR/0029-operations.md)):

```bash
tenacity cancel    research-42 -reason "user closed the tab"   # the workflow decides how to stop
tenacity terminate research-42 -reason "runaway loop"          # closed now; its code does not run again
```

A cancel wakes the workflow's blocking calls with `workflow.ErrCanceled`. Clean-up
steps run on `workflow.WithoutCancel(ctx)`. A workflow that returns the error closes
as `CANCELED`:

```go
if err := workflow.Sleep(ctx, time.Hour); errors.Is(err, workflow.ErrCanceled) {
	clean := workflow.WithoutCancel(ctx)
	_ = workflow.ExecuteActivity(clean, "ReleaseHold", id).Get(clean, nil)
	return "", err
}
```

Terminate is the hard stop: the run closes as `TERMINATED` without running workflow
code, and activities that heartbeat are cancelled.

Server flags for running it long-term:

```bash
tenacity server -retention 720h \
  -otlp-endpoint http://otel-collector:4318/v1/traces
```

* **`-retention`** deletes closed runs and their history 30 days after they close.
  Open runs are never deleted. The default keeps everything.
* **`GET /metrics`** is in the Prometheus format:
  * runs started, and runs closed by status;
  * tasks dispatched, activity attempts by outcome, expired leases;
  * the activity dispatch-latency histogram;
  * store transactions;
  * pending timers.
* **`-otlp-endpoint`** sends each run's trace to an OpenTelemetry collector when the run
  closes. It is the same trace as `tenacity trace`, and the standard
  `OTEL_EXPORTER_OTLP_*` variables work. Exports never slow the server down: if the
  collector falls behind, traces are dropped and counted.

### From source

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

### Changing workflow code while runs are open

Wrap the change in `workflow.GetVersion` (ADR-0027). Runs that already passed this point
on the old code replay as `DefaultVersion`; every other run records version 1 and takes
the new branch:

```go
if workflow.GetVersion(ctx, "add-review", workflow.DefaultVersion, 1) == 1 {
	if err := workflow.ExecuteActivity(ctx, "Review", draft).Get(ctx, &draft); err != nil {
		return "", err
	}
}
```

Before each deploy, replay runs against the new binary (`replay -check`, add
`-status RUNNING` for open runs only). It fails on any run the new code cannot replay and
counts the runs on each version (output from the integration test, E32):

```
OK                  new-1                    Doc
OK                  old-2                    Doc
OK                  old-1                    Doc
versions in use (runs that reached each change):
  review                       default: 2, 1: 1
3 runs replayed, 0 diverged or failed
```

When no running run is on `default`, raise the minimum to 1 and delete the old branch
(keep the `GetVersion` call). A run whose version the deployed code no longer supports is
not failed: its task fails as `UnsupportedVersion` and it waits, unchanged, for a worker
that supports it.

### Composing workflows (M17)

Sub-agents run as **child workflows**: each has its own history, retries, trace and
console page, and its result comes back as a Future (ADR-0030). Children can live on any
shard; durable transfer tasks carry the start and the result across.

```go
func GreetAll(ctx workflow.Context, names []string) ([]string, error) {
	futures := make([]workflow.Future, len(names))
	for i, n := range names {
		futures[i] = workflow.ExecuteChildWorkflow(ctx, "Greeting", n)
	}
	out := make([]string, len(names))
	for i, f := range futures {
		if err := f.Get(ctx, &out[i]); err != nil { // *workflow.ChildWorkflowError
			return nil, err
		}
	}
	return out, nil
}
```

A long-lived agent keeps its history short with **continue-as-new**: the run closes as
`CONTINUED_AS_NEW` and a fresh run with the same workflow ID starts from the given input,
in one transaction. Signals that arrive meanwhile are not lost.

```go
if workflow.HistoryLength(ctx) > 1000 {
	return "", workflow.NewContinueAsNewError(ctx, state)
}
```

**Schedules** start a workflow on a cron expression (UTC) or a fixed interval. By default
a fire is skipped while the previous run is still open:

```bash
tenacity schedule create -id digest -type Greeting -input '"team"' -cron "0 9 * * 1-5"
tenacity schedule list
tenacity schedule trigger digest     # fire now
tenacity schedule pause digest
```

Each fire starts `digest-<fire time>` (for example `digest-20261125T090000Z`), so a
retried fire never starts two runs. The console has a Schedules page, and each run page
links its parent, children and continued runs. Cluster mode does not support children or
schedules yet.

### TypeScript SDK (M18)

[`sdk-ts/`](sdk-ts/README.md) brings workers, clients and workflows to TypeScript, over
the same HTTP API. It has no dependencies and needs no build step; it runs on Node 23.6
or newer. A TypeScript worker and a Go worker can serve the same queue: each SDK replays
the other's histories (ADR-0031).

```ts
const Greeting: WorkflowFn<string, string> = async (ctx, name) => {
  const g = await ctx.executeActivity<string>("Greet", name);
  return ctx.executeActivity<string>("Shout", g);
};
```

```bash
node sdk-ts/examples/worker.ts           # serves the example workflows, like the Go worker
node --test "sdk-ts/test/**/*.test.ts"   # replay ports, worker, cross-SDK conformance
```

The conformance fixtures are 12 recorded runs from each SDK's worker. They cover
sequence, fan-out, retries, failure, children, continue-as-new, cancel and terminate.
Both SDKs replay both sets, task by task (`examples/conformance_test.go` on the Go side).

Any run of a workflow, including the earlier runs of a continue-as-new chain, can be
fetched with `GET /v1/workflows/{id}/history?run_id=…`. `tenacity replay -check` now
replays each listed run's own history.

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
(cd sdk-ts && node --test "test/**/*.test.ts")              # TypeScript SDK, Node >= 23.6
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

### Models, tools and MCP (M15)

Providers: `anthropic.Provider` (Claude, on the official Go SDK), `openai.New`, and
`openrouter.Provider`. `agent.RunTools` is the tool-calling loop as durable steps. Each
model call and each tool call is recorded, so a crash resumes the loop without repeating
finished calls. Tools come from Go functions or from MCP servers
([ADR-0028](docs/ADR/0028-providers-tool-loop-and-mcp.md)):

```go
// worker
agent.RegisterLLM(w, &anthropic.Provider{Stream: true})          // ANTHROPIC_API_KEY
agent.RegisterTool(w, "calculate", calculate)                     // func(ctx, In) (string, error)
mcp.Register(w, &mcp.Server{Name: "files", Command: "npx", Args: []string{"-y", "@modelcontextprotocol/server-filesystem", "."}})

// workflow
tools, err := mcp.Tools(ctx, "files")                             // recorded: replay never calls the server
tools = append(tools, agent.Tool{Spec: calculatorSpec}, agent.Tool{Spec: paySpec, RequireApproval: true})
res, err := agent.RunTools(ctx, budget, agent.LLMRequest{Model: "claude-opus-5-5", MaxTokens: 4000,
	Messages: []agent.Message{{Role: "user", Content: question}}}, tools, agent.LoopOptions{})
```

```bash
go run ./examples/toolagent worker                        # or -provider openai|openrouter -model ID
go run ./examples/toolagent ask "What is 17.5% of 2,340, plus 3 to the power of 7?"
```

## Layout

| Path | What |
|---|---|
| `api/` | wire types: events, commands, requests |
| `internal/store/` | `Store` interface; SQLite (pure Go, one file per shard) and Postgres (one schema per shard) |
| `internal/server/` | history service, leases, retries, reaper, timer loops, signals, cancel and terminate, child workflows and transfers, schedules, retention, metrics, trace export, HTTP, API keys |
| `internal/schedule/` | cron parser and next-fire calculation |
| `internal/server/console/` | the web console (HTML, CSS, JS embedded in the binary) |
| `internal/matching/` | in-memory dispatch index, weighted round-robin across tenants |
| `internal/verify/` | offline invariant checker (`tenacity verify`) |
| `internal/effector/`, `internal/chaosapp/`, `cmd/chaos/` | mock side-effect ledger, chaos workflow, crash harness |
| `cmd/fairbench/`, `cmd/timerbench/` | fairness and timer benchmarks |
| `cmd/bench/` | engine benchmarks: starts/s, dispatch latency, end-to-end, shard scaling |
| `sdk/agent/`, `sdk/agent/openrouter/` | LLM activities, budgets, approval, tool loop, trace enrichment; OpenAI-compatible provider |
| `sdk/agent/anthropic/`, `sdk/agent/openai/`, `sdk/agent/mcp/` | Claude on the Messages API, OpenAI, MCP servers as tools |
| `sdk/debugger/`, `sdk/tracing/` | replay debugger, OpenTelemetry traces from history |
| `examples/research/`, `cmd/research-agent/` | research agent demo; `drill` fault drills |
| `cmd/agentgate/` | 1,000-workflow agent acceptance gate |
| `internal/raft/`, `internal/raftsim/`, `cmd/raftsim/` | Raft as a pure state machine; deterministic simulator and swarm runner |
| `internal/kv/`, `internal/kvsim/`, `internal/linz/` | metadata KV with client sessions; simulated workload; linearizability checker |
| `internal/ownership/`, `internal/meta/`, `internal/cluster/` | shard ownership (CAS + fencing epochs) and its controller; real Raft node over HTTP; one cluster node wired together |
| `sdk/workflow/` | coroutine dispatcher, replay engine, non-determinism detection |
| `sdk/worker/`, `sdk/activity/`, `sdk/client/` | worker runtime, activity API, HTTP client |
| `sdk-ts/` | TypeScript SDK: client, worker, workflow replay, example twins, conformance fixtures (`sdk-ts/test/fixtures/`) |
| `cmd/tenacity/` | CLI |
| `examples/`, `examples/starter/` | demo workflows; the smallest program to copy; `conformance_test.go` replays the TypeScript-recorded histories |
| `Dockerfile`, `docker-compose.yml`, `.github/workflows/` | image, local stack with Postgres, CI and releases |
| `site/` | the product page with the live crash demo (static HTML, deployed by Vercel from `site/public/`) |
| `test/integration/`, `test/property/`, `test/chaos/` | end-to-end, property-based and crash tests |
