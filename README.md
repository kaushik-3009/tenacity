# Tenacity

A durable execution engine for long-running AI-agent workflows, written from scratch in Go.
Workflow code is ordinary Go. Every decision it makes is recorded in an append-only event
log, and a crashed workflow resumes on any worker by deterministically replaying that log.

**Status: Milestones 1 (single-node engine) and 2 (crash safety) complete.** See [docs/DESIGN.md](docs/DESIGN.md)
for the full plan, [docs/ADR/](docs/ADR/) for the design decisions, and
[docs/EVIDENCE.md](docs/EVIDENCE.md) for every measured number.

## Quick start (M1)

```bash
go build -o bin/tenacity ./cmd/tenacity
./bin/tenacity server -db tenacity.db          # terminal 1
./bin/tenacity worker                          # terminal 2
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

## Crash test (M2)

One command starts 500 agent workflows, keeps 4 worker processes alive while killing one
about every second (plus crash hooks, including after a side effect but before its result
is recorded), and checks that every workflow completed, every side effect was applied
exactly once, and every history passes the invariant and replay checks:

```bash
go build -o bin/chaos ./cmd/chaos
./bin/chaos -workflows 500 -workers 4 -kill-every 1s -seed 1      # exit 0 = pass, report.json in -dir
./bin/chaos -workflows 500 -workers 4 -kill-every 1s -seed 1 -no-dedup   # negative control: must FAIL
./bin/tenacity verify -db <dir>/chaos.db -quiescent                # re-check any database offline
```

Measured results are in [docs/EVIDENCE.md](docs/EVIDENCE.md) (E6, E6b, E7).

## Layout

| Path | What |
|---|---|
| `api/` | wire types: events, commands, requests |
| `internal/store/` | `Store` interface + SQLite (pure Go) implementation |
| `internal/server/` | history + matching service, leases, retries, reaper, HTTP |
| `sdk/workflow/` | coroutine dispatcher, replay engine, non-determinism detection |
| `sdk/worker/`, `sdk/activity/`, `sdk/client/` | worker runtime, activity API, HTTP client |
| `cmd/tenacity/` | CLI |
| `examples/` | demo workflows |
| `test/integration/`, `test/property/` | end-to-end and property-based tests |
