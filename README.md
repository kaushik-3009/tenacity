# Tenacity

A durable execution engine for long-running AI-agent workflows, written from scratch in Go.
Workflow code is ordinary Go. Every decision it makes is recorded in an append-only event
log, and a crashed workflow resumes on any worker by deterministically replaying that log.

**Status: Milestones 1–6 complete:**
* a single-node engine;
* crash safety;
* sharding, fair matching, durable timers and signals;
* my own Raft with deterministic simulation, shard ownership with fencing, and a
  multi-node cluster mode;
* an agent layer (LLM calls with crash-safe budgets, human approval, a replay debugger,
  OpenTelemetry traces);
* benchmarks and a 1,000-agent acceptance gate.

Start with **[docs/WRITEUP.md](docs/WRITEUP.md)** for the story and the headline numbers.
[docs/DESIGN.md](docs/DESIGN.md) has the full plan, [docs/ADR/](docs/ADR/) the design
decisions, and [docs/EVIDENCE.md](docs/EVIDENCE.md) every measured number.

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
| `internal/store/` | `Store` interface + SQLite (pure Go) implementation, one file per shard |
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
