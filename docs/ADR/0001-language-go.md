# ADR-0001: Implementation language — Go

Status: Accepted (2026-11-17)

## Context
Tenacity has two very different halves:

1. **Server**: I/O bound (store transactions, long polls, timers), highly concurrent
   (thousands of parked long-poll connections), plus a Raft implementation.
2. **SDK**: workflow code must be *suspended* at every durable call (`ExecuteActivity`,
   `Sleep`) and resumed later, possibly on another machine after replay.

Candidates: Go, Rust.

## Decision
Go for both server and the first SDK.

## Rationale
* **Suspension model for the SDK.** Workflow code must look sequential to the user. In Go each
  workflow runs on its own goroutine, and a cooperative scheduler hands control back and forth
  over channels (one runnable coroutine at a time). This is the model Temporal's Go SDK uses, and
  it needs no language support. In Rust the natural tool is `async`, and making a custom executor
  deterministic is doable but much harder for users, who must write `async` code and fight
  `Send`/lifetime bounds across await points.
* **Concurrency on the server.** Goroutines and `context` make long-polling and per-shard loops
  cheap and simple. Rust/tokio would have similar runtime cost but more code.
* **Iteration speed.** This is a one-person project with six milestones. Go compiles fast and
  has a smaller surface, so more time goes into correctness tests (property, chaos, simulation)
  and less into fighting the compiler.
* **Ecosystem.** Pure-Go SQLite (`modernc.org/sqlite`, no cgo), Porcupine (a linearizability
  checker written in Go), OpenTelemetry Go, `pgregory.net/rapid` for property tests.

## Costs we accept (be ready to defend)
* **GC pauses** add tail latency. For this workload p99 is dominated by store fsync (milliseconds),
  not GC (sub-millisecond with GOGC defaults at our heap sizes). We will check this in M6 rather than
  assume it: report GC pause p99 from `runtime/metrics` next to dispatch p99.
* **No compile-time help against non-determinism.** Go happily lets workflow code call
  `time.Now()`, `rand`, or `go func()`. We mitigate with (a) runtime detection via replay
  diffing, (b) SDK replacements (`wf.Now`, `wf.SideEffect`, `wf.Go`), (c) a later `go vet`
  analyzer that flags banned calls in workflow packages. Rust wouldn't solve this either.
* **Deterministic simulation (M4)** wants control over all scheduling. Go's runtime scheduler
  is not controllable, so the Raft core is written as a **pure state machine**
  (`Step(msg) -> []msg`, `Tick()`), with no goroutines inside, driven by a seeded single-threaded
  simulator. This is the etcd/raft design, and it makes the language's scheduler irrelevant to
  determinism.

## Alternatives rejected
* **Rust**: stronger memory/thread safety, no GC. Rejected for SDK ergonomics and velocity, as
  above. Would reconsider for a custom storage engine (M≥6), which could be a separate process
  behind the store interface.
