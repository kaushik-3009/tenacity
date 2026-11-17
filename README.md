# Tenacity

A durable execution engine for long-running AI-agent workflows, written from scratch in Go.
Workflow code is ordinary Go. Every decision it makes is recorded in an append-only event
log, and a crashed workflow resumes on any worker by deterministically replaying that log.

**Status: Milestones 1–4 complete** (single-node engine; crash safety; sharding, fair
matching, durable timers and signals; own Raft with deterministic simulation, shard
ownership with fencing, and a multi-node cluster mode). See [docs/DESIGN.md](docs/DESIGN.md) for the full
plan, [docs/ADR/](docs/ADR/) for the design decisions, and
[docs/EVIDENCE.md](docs/EVIDENCE.md) for every measured number.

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
| `internal/raft/`, `internal/raftsim/`, `cmd/raftsim/` | Raft as a pure state machine; deterministic simulator and swarm runner |
| `internal/kv/`, `internal/kvsim/`, `internal/linz/` | metadata KV with client sessions; simulated workload; linearizability checker |
| `internal/ownership/`, `internal/meta/`, `internal/cluster/` | shard ownership (CAS + fencing epochs) and its controller; real Raft node over HTTP; one cluster node wired together |
| `sdk/workflow/` | coroutine dispatcher, replay engine, non-determinism detection |
| `sdk/worker/`, `sdk/activity/`, `sdk/client/` | worker runtime, activity API, HTTP client |
| `cmd/tenacity/` | CLI |
| `examples/` | demo workflows |
| `test/integration/`, `test/property/`, `test/chaos/` | end-to-end, property-based and crash tests |
