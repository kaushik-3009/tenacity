# Tenacity — Design

Status: draft v1 (2026-11-17). Covers the whole system; only Milestone 1 is being built now.
Sections marked **(M≥n)** are designed but not implemented until milestone n.

---

## 1. Problem statement

Long-running AI agent workflows (research agents, coding agents, approval-gated ops bots) run
for minutes to days and are made of slow, expensive, failure-prone steps: LLM calls (seconds,
dollars, rate limits), tool calls with real side effects (send email, charge card, open PR), waits
on humans (hours to days), and timers.

Running these as ordinary processes fails in predictable ways:

* A crash or deploy loses all in-memory progress; restarting from scratch re-pays every LLM call
  and **re-executes side effects** (two emails, two charges).
* Retries are ad hoc, so token/dollar spend is unbounded and invisible.
* There is no record of what the agent saw and decided, so failures can't be debugged after
  the fact.

**Tenacity** is a durable execution engine: workflow code is ordinary Go, every externally
visible decision is recorded in an append-only per-workflow event log, and a crashed workflow is
recovered on any worker by *replaying* its code against that log. Completed steps return their
recorded results instead of running again. Side-effecting steps carry stable idempotency keys so
a step that crashed mid-flight can be safely retried.

## 2. Goals

1. Workflows survive worker crashes (`TerminateProcess` / `kill -9`) at any instruction with
   zero lost workflows and zero duplicated side effects at idempotency-honouring effectors.
2. Deterministic replay with loud non-determinism detection (a diff, not silent corruption).
3. Activities with retries, exponential backoff, timeouts, heartbeats and leases.
4. Durable timers and signals; human approval waits that last days.
5. Agent-aware: per-workflow token and dollar budgets enforced durably across retries and
   crashes; a replay debugger that shows each LLM prompt/response.
6. Horizontal scale via sharding by workflow ID; cluster metadata on a home-grown Raft tested
   with deterministic simulation.
7. Every performance claim backed by a reproducible command in `docs/EVIDENCE.md`.

## 3. Non-goals

* **Not a Temporal replacement.** No multi-cluster replication, archival, visibility search
  language, versioning API beyond a minimal `GetVersion`, or child-workflow trees (stretch).
* **No exactly-once against arbitrary external systems.** That is impossible in general
  (see ADR-0003); we provide at-least-once *attempts* plus stable idempotency keys, which is
  effectively-once only where the effector deduplicates.
* **No multi-region, no multi-tenant isolation beyond fair scheduling.** Tenants are a
  scheduling and budgeting concept, not a security boundary. API keys with coarse roles
  (ADR-0025) protect the server as a whole.
* **No production hardening of the storage layer.** SQLite/Postgres are the system of record;
  a custom LSM/WAL is an optional later experiment behind the storage interface.
* **No real LLM provider dependency in tests or benchmarks.** LLM calls go through an interface;
  tests use a deterministic fake. Real providers are an adapter.
* **A small UI only.** The web console (ADR-0026) is a client of the public API; there is
  no separate front-end build.

## 4. Architecture

```
                         ┌──────────────────────────────────────────────┐
  tenacity CLI ─HTTP──►  │  Frontend (API: start, signal, describe,     │
  SDK client  ─HTTP──►   │            history, poll, complete)          │
                         └───────┬──────────────────────┬───────────────┘
                                 │                      │
                    ┌────────────▼─────────┐  ┌─────────▼──────────────┐
                    │  History service     │  │  Matching service      │
                    │  - append events     │  │  - task queues         │
                    │    (CAS on next_id)  │  │  - long poll           │
                    │  - state transitions │  │  - leases + heartbeats │
                    │  - retry/backoff     │  │  - fair (per-tenant)   │
                    └───┬──────────────┬───┘  └──────────┬─────────────┘
                        │              │                 │
                        │     ┌────────▼───────┐         │
                        │     │ Timer service  │         │
                        │     │ (time buckets) │         │
                        │     └────────┬───────┘         │
                        ▼              ▼                 ▼
                    ┌──────────────────────────────────────────┐
                    │ Store interface (SQLite now; Postgres;   │
                    │ later own WAL/LSM) — one txn per         │
                    │ "append events + enqueue tasks/timers"   │
                    └──────────────────────────────────────────┘

        (M≥4) Cluster metadata: shard → owner map, membership, fencing epochs
              stored in a 3/5-node Raft group (own implementation).

   Workers (separate processes, many):
   ┌───────────────────────────────────────────────────────────┐
   │ poll workflow task ─► replay history through workflow code │
   │   (deterministic coroutine scheduler) ─► new commands      │
   │ poll activity task ─► run LLM/tool call with idem. key ─►  │
   │   heartbeat lease ─► complete/fail with lease token        │
   └───────────────────────────────────────────────────────────┘
```

### 4.1 Process layout per milestone

| Milestone | Processes |
|---|---|
| M1 | `tenacity server` (frontend+history+matching+timers, one SQLite file), `tenacity worker`, `tenacity` CLI |
| M2 | same, plus a `chaos` harness that spawns and kills worker processes, and a mock effector service with an idempotency ledger |
| M3 | N shards inside one server process, many workers, timers at scale |
| M4 | multiple server nodes; shard ownership from Raft metadata; fencing epochs on every write |
| M5 | agent SDK layer (budgets, approvals), replay debugger, OTel |

### 4.2 Workflow execution model (the core)

A workflow run is driven by **workflow tasks**. A workflow task means "new events arrived; run
the workflow code forward until it blocks again."

1. Worker leases a workflow task with the run's full history, or, if this worker completed
   the run's previous task and still holds its execution, only the events since (M10,
   ADR-0023).
2. Worker instantiates workflow code inside a **deterministic coroutine scheduler**: the
   workflow function runs on a goroutine but only one coroutine runs at a time and control is
   handed off explicitly, so scheduling order is a pure function of history.
3. Replay: every SDK call (`ExecuteActivity`, `Sleep`, `AwaitSignal`, `SideEffect`) produces a
   **command** with a monotonically increasing per-run sequence number. During replay, each
   command is matched against the next recorded command-event in history. A mismatch in type,
   sequence, activity name or input hash is a **non-determinism error** (§7, F6).
4. Results for already-completed commands are delivered from history; new commands (beyond the
   end of history) are collected.
5. Worker completes the workflow task with the new commands. History service appends them as
   events **in a single transaction conditioned on `next_event_id`** (optimistic concurrency)
   and enqueues the resulting activity tasks/timers in the same transaction.

Activity tasks are leased, executed, heartbeated, and completed with the lease token. Completion
appends `ActivityCompleted` and schedules a new workflow task — again one transaction.

## 5. Data model

All tables live behind `store.Store` (Go interface). **Each shard is a separate SQLite
file** (`<data-dir>/shard-NNNN.db`) with this schema; `cluster.json` fixes the shard count
(ADR-0007). The shard of a workflow is `FNV-1a-32(workflow_id) mod N`, so there is no
`shard_id` column: placement is implied by which file a row is in. Schema as built (M3,
`PRAGMA user_version = 3`):

```sql
workflows(
  run_id        TEXT PRIMARY KEY,          -- random 128-bit hex
  workflow_id   TEXT NOT NULL,             -- user-chosen, unique among open runs
  tenant        TEXT NOT NULL,
  type          TEXT NOT NULL,
  task_queue    TEXT NOT NULL,
  status        TEXT NOT NULL,             -- RUNNING|COMPLETED|FAILED
  next_event_id INTEGER NOT NULL,          -- CAS guard for appends
  result, failure, last_task_failure BLOB,
  created_at, updated_at, closed_at
)
UNIQUE (workflow_id) WHERE status = 'RUNNING'

events(
  run_id    TEXT, event_id INTEGER,        -- PK (run_id, event_id), contiguous from 1
  type      TEXT, payload BLOB (JSON), created_at
)

tasks(                                     -- both workflow and activity tasks
  task_id     INTEGER PRIMARY KEY AUTOINCREMENT, -- never reused; wire ID = task_id<<10 | shard
  kind        TEXT,                        -- WORKFLOW|ACTIVITY
  task_queue  TEXT, tenant TEXT,
  run_id      TEXT, workflow_id TEXT, scheduled_event_id INTEGER,
  attempt     INTEGER,
  visible_at  INTEGER,                     -- backoff: not dispatchable before this
  lease_owner TEXT NULL, lease_token INTEGER, lease_expires_at INTEGER NULL,
  started_at  INTEGER NULL,                -- current attempt start (caps heartbeat extension)
  payload     BLOB                         -- activity schedule (name, input, key, policy, timeouts)
)
UNIQUE (run_id) WHERE kind = 'WORKFLOW'    -- I9

timers(                                    -- ADR-0009: B-tree on fire_at, nothing in memory
  run_id TEXT, seq INTEGER, fire_at INTEGER,
  PRIMARY KEY (run_id, seq)
)
INDEX (fire_at)
```

In memory (not durable, rebuilt from the tables): the matcher's dispatch index of unleased
tasks per (kind, queue, tenant) (ADR-0008).

### 5.1 Event types

| Event | Key fields | Written when |
|---|---|---|
| `WorkflowStarted` | type, input, task_queue, tenant, budget | start |
| `WorkflowTaskCompleted` | worker id, number of commands | worker returns commands |
| `ActivityScheduled` | seq, name, input, idempotency_key, retry policy, timeouts | command |
| `ActivityAttemptFailed` | seq, attempt, error, retryable, usage | non-final failure (kept so budgets/debugger see every paid attempt) |
| `ActivityCompleted` | seq, attempt, result, usage | success |
| `ActivityFailed` | seq, attempt, error | final failure (retries exhausted / non-retryable) |
| `TimerStarted` / `TimerFired` | seq, timer_duration, fire_at | command / per-shard timer loop |
| `SignalReceived` | signal_name, payload (in `input`) | external signal |
| `MarkerRecorded` | seq, name, value | `SideEffect`, `GetVersion`, `Now` |
| `WorkflowCompleted` / `WorkflowFailed` | result / error | terminal command |

**Idempotency key** = `"{workflow_id}/{run_id}/{seq}"`. It is derived from history, not chosen
at execution time, so every attempt of the same logical step — on any worker, after any crash —
carries the same key.

## 6. Invariants

These are checked by tests (unit, property, chaos) and by an offline `tenacity verify` command
that scans the store.

* **I1 Append-only, gapless.** For each run, event IDs are exactly `1..next_event_id-1`.
  Events are never updated or deleted.
* **I2 Single terminal.** A run has at most one terminal event, and if present it is the last
  event; status in `workflows` agrees with it.
* **I3 One outcome per step.** Each `ActivityScheduled(seq)` has at most one of
  `ActivityCompleted(seq)` / `ActivityFailed(seq)`; same for `TimerStarted`/`TimerFired`.
* **I4 Replay determinism.** Replaying the workflow code over any *committed* prefix of its
  history (one that ends at a transaction boundary, i.e. never between a
  `WorkflowTaskCompleted` and its command events) produces commands equal to the recorded
  command events of that prefix, with results delivered in the batches recorded by each
  `WorkflowTaskCompleted.seen_event_id`.
* **I5 Fencing.** A completion/heartbeat carrying a lease token that is not the task's current
  token is rejected and has no effect on history.
* **I6 No duplicate effects.** For each idempotency key, the mock effector's ledger records
  at most one applied effect. (Holds only for effectors that honour keys; ADR-0003.)
* **I7 Liveness / no orphans.** Every `RUNNING` run has at least one of: a pending workflow
  task, a pending activity task, a pending timer, or an outstanding signal wait. Checked at
  quiescence in tests. **Boundary:** workflow code that blocks on a workflow-internal future
  nobody will ever set (e.g. a race where every branch failed and none resolves the result)
  is a user-code deadlock. The engine has delivered every result and has nothing left to do;
  it cannot repair that. The property test hit exactly this case in its own workflow code
  (2,000-case run, 2026-11-17). Planned (M5): surface "RUNNING, no pending work, code
  blocked" in `describe` so such runs are visible rather than silently idle.
* **I8 Budget bound.** `recorded_spend ≤ budget + max_cost_of_one_call`. Pre-flight checks
  reserve estimated cost; the overshoot bound comes from estimate error on the final call.
  (M5, exact bound in ADR.)
* **I9 Workflow task exclusivity.** At most one workflow task exists per run (unique index
  `tasks_one_wft_per_run`), and only the holder of its current lease token can complete it.
  The `next_event_id` CAS inside `AppendEvents` is a second, storage-level guard against
  concurrent appends. It does **not** fence workers: they don't send an expected event ID,
  because results may legitimately be appended while their task is in flight.
* **I10 Placement.** Every run is stored in shard `FNV-1a(workflow_id) mod N`, N never
  changes for a data dir, and at most one open run per workflow ID exists across all shards.
* **Timers (part of I2/I3).** Each `TimerStarted(seq)` has at most one `TimerFired(seq)`; a
  pending timer row exists iff started and not fired; closed runs have no timer rows.
* **Signals.** A signal acknowledged to the client (2xx) is in history and is delivered to
  workflow code before the workflow can close (ADR-0010).

## 7. Failure modes

| # | Failure | Detection | Handling |
|---|---|---|---|
| F1 | Worker dies holding an activity task | lease expires (no heartbeat within `heartbeat_timeout`, or `start_to_close` elapsed) | task becomes visible again; attempt+1; new lease token. Old worker's late completion fails I5 fencing. Effect may have happened → idempotency key makes the retry a no-op at the effector. |
| F2 | Worker dies holding a workflow task | lease expires | task re-leased; another worker replays from history. No side effects happen in workflow tasks, so this is always safe. |
| F3 | Worker dies **after** effect, **before** recording | as F1 | the gap that makes "exactly-once" impossible in general; closed by the key (ADR-0003). Chaos test targets this window explicitly with a kill hook between "effect returned" and "complete RPC". |
| F4 | Two workers complete the same task (lease expired, original was slow) | lease token mismatch | second (stale) completion rejected: `409 stale lease`. |
| F5 | Concurrent workflow-task completions for one run (e.g. slow worker after lease expiry) | only one workflow task row per run; lease token mismatch | the stale completion gets `409 stale_lease` and its commands are discarded. Results that arrived while a task was in flight (id > `seen_event_id`) cause the task to be re-dispatched instead of deleted. |
| F6 | Non-deterministic workflow code | replay command ≠ recorded event | workflow task fails with `NonDeterminismError` containing a structured diff (expected event, got command, seq, both payload hashes). The run is **not** advanced; it stays blocked and visible as `stuck: nondeterminism` until code is fixed and the task retried. Never silently "patched". |
| F7 | Activity returns retryable error | worker reports failure | `ActivityAttemptFailed` appended; task re-enqueued with `visible_at = now + backoff(attempt)` (exponential, jitter from a seeded RNG, capped); final failure after `max_attempts` → `ActivityFailed`, delivered to workflow code as an error. |
| F8 | Server crash | process restart | all state is in the store; transactions are atomic, so either the events and their tasks exist or neither does. Leases held at crash time expire normally. Timers are rows, re-scanned on start. |
| F9 | Store write fails / disk full | error from store | request fails; nothing partially applied (single transaction); client retries. |
| F10 | Clock skew between server nodes (M4) | — | leases are judged only by the server that owns the shard, using its own monotonic clock; fencing epochs from Raft prevent a deposed owner from writing. Worker clocks are never trusted. |
| F11 | Network partition / message loss (M4) | simulation | Raft safety under partitions; shard owner without quorum lease stops serving. |
| F12 | Poison payload / workflow panics | recover() in worker | workflow task fails with the panic; retried with backoff; surfaced in `describe`. Unlike F6, a panic in user code is retried because it may be transient (e.g. OOM). |
| F13 | Budget exhausted (M5) | pre-flight check against durable spend | activity not dispatched; `BudgetExceeded` error delivered to workflow code, which may degrade or fail. |
| F14 | Dispatch index loses or misses a task reference (restart, failed lease attempt, bug) | startup + periodic `ScanTasks` (the task stays unleased in the shard) | reference re-added; the cost is latency of up to one scan interval, never lost work (ADR-0008). Failed lease attempts re-add their reference immediately (found by chaos, E9 context). |
| F15 | Stale dispatch reference (task already leased, deleted, or not yet visible) | `LeaseTask(id)` condition fails | skipped, or re-queued at its real `visible_at`. |
| F16 | Signal arrives while the workflow's last task decides to complete | `HasEventsAfter(seen_event_id)` at completion | completion rejected (`unhandled_events`), nothing appended, task re-dispatched (ADR-0010). |
| F17 | Long O(n) query on a shard (COUNT, full scan) | latency spike on that shard | avoided on hot paths: a shard has one connection, so the query blocks it (E10). |
| F18 | Server killed with timers due during the outage | timer loop on restart reads the earliest `fire_at` | due timers fire immediately after restart (measured 0.1–0.4 s late in E9); none lost or doubled. |

## 8. Metric definitions

Every benchmark reports these exactly as defined; EVIDENCE.md records config and hardware.

* **Workflow starts/sec**: number of `StartWorkflow` requests that returned success (i.e.
  `WorkflowStarted` + first workflow task durably committed) divided by wall-clock duration of
  the measurement window, with C concurrent closed-loop clients. Reported with C.
* **Activity dispatch latency**: `t(worker receives activity task from poll) − t(commit of the
  ActivityScheduled event)`, both taken from the server's monotonic clock (receive time is
  stamped by the server when the poll response is written). p50/p99 over all activities in the
  run. Excludes activity execution time.
* **Workflow end-to-end latency**: `t(WorkflowCompleted commit) − t(WorkflowStarted commit)`.
* **Recovery time after worker crash**: for each task held by a killed worker,
  `t(task completed by another worker) − t(kill)`. Dominated by lease/heartbeat timeout; reported
  together with that timeout, since it is a configuration-bound number, not a speed number.
  It includes retry backoff and queue wait (ADR-0006). Implementation details (how orphans
  are found and which clock stamps what) are in EVIDENCE E6. Reported alongside it:
  **detection time** = `t(lease-expiry ActivityAttemptFailed) − t(kill)`.
* **Throughput vs shards**: completed workflows/sec of a fixed workflow shape (N sequential
  no-op activities) as shard count grows, worker count fixed and recorded.
* **Duplicate side effects**: count of idempotency keys with >1 applied entry in the effector
  ledger. Target and acceptance gate: 0.
* **Lost workflows**: runs started but not in a terminal state at the end of the run after a
  quiescence deadline. Target: 0.

## 9. Test strategy

Commands are run separately and their raw output is what gets reported.

| Layer | What | Command |
|---|---|---|
| Unit | event codec, backoff math, idempotency key derivation, lease logic, replay matcher | `go test ./... -short` |
| Property-based | replay state machine: random workflow programs (sequences/branches of activities, timers, signals) × random interleavings of event arrival; check I1–I4 and that replay of any prefix reproduces the commands. Uses `pgregory.net/rapid` (shrinking). | `go test ./internal/replay -run Prop` |
| Integration | in-process server + SQLite file + real worker loop over HTTP; start/complete/retry/timeout/signal/nondeterminism scenarios | `go test ./test/integration/...` |
| Crash (M2) | spawn worker processes, kill at random points including the F3 window, assert I5/I6/I7 | `go run ./cmd/chaos -seed S -workflows N` |
| Simulation (M4) | Raft and shard ownership under a seeded scheduler with simulated network/clock; ≥10k seeds; every failing seed is replayable | `go run ./cmd/raftsim -seeds 10000` (swarm profiles; `-seed N -v` replays one); `go test ./internal/raftsim` |
| Linearizability (M4) | own checker (`internal/linz`, Wing & Gong + memoization, per-key) over metadata-KV client histories from simulation; negative controls must fail | `go run ./cmd/raftsim -kv -seeds 10000` |
| Static | `go vet ./...`, `staticcheck ./...`, `gofmt -l .` | separate commands |
| Race | `go test -race ./...` (needs cgo on Windows; run in Linux container if unavailable) | separate |
| Bench | `go run ./cmd/bench ...` with fixed config | separate, results to EVIDENCE.md |

Determinism hygiene: every random source in server/test code is a seeded `*rand.Rand`
passed explicitly; time comes from a `clock.Clock` interface (real or simulated).

## 10. Milestones (ordered; each must work end to end before the next starts)

- [x] **M1 Single-node engine** (done 2026-11-17 at `3ea2950`; EVIDENCE E1–E4)
  - [x] store interface + SQLite implementation (pure-Go driver, no cgo)
  - [x] history service: start, append-with-CAS, terminal states
  - [x] matching: task table, long poll, leases, lease expiry, fencing tokens
  - [x] Go SDK: deterministic coroutine scheduler, `ExecuteActivity`, replay matcher with diff
  - [x] activity retries with exponential backoff + jitter, start-to-close timeout
  - [x] HTTP API, `tenacity server|worker|start|describe|history|list` CLI
  - [x] unit + property + integration tests; first EVIDENCE entry
  - Deferred from M1: activity heartbeats (M2), `wf.SideEffect`/`GetVersion` markers (M5),
    race-detector run (needs a cgo toolchain).
- [x] **M2 Crash safety** (done 2026-11-17 at `f86b029`; EVIDENCE E5–E7, ADR-0006)
  - [x] activity heartbeats (auto, capped at start-to-close), heartbeat-timeout detection
  - [x] mock effector with idempotency ledger + no-dedup negative control
  - [x] crash hooks incl. the F3 window; chaos harness killing real worker processes
  - [x] `tenacity verify` offline invariant checker (I1–I4, I7, I9)
  - [x] report: lost = 0, duplicated = 0, missing = 0, recovery-time distribution
  - [x] found and fixed: recovered workflow tasks queued behind the backlog (E7)
  - Not covered: server crashes at scale (only the n=1 demo, E3), effector crashes,
    non-key-native effectors (ADR-0003 classes 2–3).
- [x] **M3 Sharding, multiple workers, timers** (done 2026-11-17 at `ef6c6d3`; EVIDENCE
  E8–E11, ADR-0007…0010)
  - [x] one store per shard, hash routing, fixed shard count (I10), global task IDs
  - [x] matching: in-memory dispatch index over durable tasks, weighted round-robin across
    tenants (FIFO baseline), repair scan; fairness experiment
  - [x] durable timers (`Sleep`/`NewTimer`), per-shard timer loops; 1M-pending benchmark
  - [x] signals, `Await`/`AwaitWithTimeout`, unhandled-event rejection
  - [x] chaos v2: server hard-kills + timers + approval signals on 4 shards
  - Deferred: `CancelTimer`, signal request-ID dedup, paged repair scan, multiple server
    nodes (M4), throughput-vs-shards benchmark (M6).
- [x] **M4 Raft metadata** (done 2026-11-17, tag `v0.4.0`; EVIDENCE E12–E18, ADR-0011–0014; follow-up E19, ADR-0015): own
  Raft (election, log replication, snapshots minimal), shard ownership with fencing epochs, deterministic simulation harness, linearizability check.
  - [x] Raft core as a pure state machine (ADR-0011)
  - [x] snapshots and log compaction, `MsgSnap` catch-up, Snapshot Safety check in the
    simulator, bounded reply-driven appends (ADR-0016, E20)
  - [x] deterministic simulator: swarm profiles, leader-targeted crashes, clock skew,
    safety + liveness checks; found and fixed a liveness bug (E12); 5/5 planted bugs caught (E13)
  - [x] replicated metadata KV with client sessions; linearizability checker (ADR-0012, E14)
  - [x] shard ownership with fencing epochs on every shard write (ADR-0013, E16)
  - [x] multiple server nodes using it: `tenacity server -node-id -peers`, request forwarding,
    multi-node workers; chaos harness kills real node processes (ADR-0014, E18)
  - [x] ownership round = 1 Raft entry (`kv.Op.Also` batch reads) and lazy commit-index
    persistence: idle 3-node cluster 0.23 → 0.13 cores at defaults (E19, ADR-0015)
  - Deferred: client-session expiry in the metadata KV, chunked snapshot transfer,
    membership changes, rebalancing when a node
    returns, data replication across machines (shared storage only), fenced reads,
    measuring the epoch-check cost (M6).
- [x] **M5 Agent layer** (done 2026-11-18; EVIDENCE E21, ADR-0017, ADR-0018): LLM/tool activity helpers, token+dollar budgets (durable,
  reservation-based), human approval via signals + durable timers, replay debugger CLI,
  OpenTelemetry traces, demo research agent. `sdk/agent`, SDK only, no server changes (ADR-0017).
  - [x] `CallLLM`: one provider call per activity attempt, retries in workflow code;
    `Provider` interface; `NotBilled` failures release their reservation
  - [x] budgets derived from history: reserve an upper bound before each call, settle
    actual usage after, keep the reservation when the outcome is unknown; tested across
    a server + worker crash mid-call (ADR-0017)
  - [x] `RequestApproval` (notify activity + signal + durable timer), `PendingApprovals`
    from history, `tenacity approvals` / `tenacity approve`; budget top-up via approval
  - [x] replay debugger: `tenacity replay ID` / `-file` / `-check` (`sdk/debugger`, embeddable);
    per-task timeline of results, `workflow.Log` lines and commands vs history, with LLM usage
    and approval annotations; `-check` replays many runs as a deploy gate
  - [x] OpenTelemetry traces derived from history (ADR-0018): `tenacity trace ID` (tree, OTLP
    JSON, `-otlp` export); GenAI attributes on LLM spans, approval-wait spans
  - [x] demo research agent (`examples/research`, `cmd/research-agent`): plan, parallel
    Wikipedia tool loops, cited report, budget top-up approval, publish approval;
    OpenRouter provider (`sdk/agent/openrouter`, free models) and an offline fake
  - [x] live on a real model (E21): 3 runs on OpenRouter free tier incl. a worker + server
    hard kill mid-call; fixes forced by it: reasoning headroom, empty-answer handling,
    Wikipedia pacing
  - Deferred: workflow versioning (old runs stop replaying after an incompatible change, as
    the replay gate showed in E21), cross-run budgets, live trace streaming / worker-side
    span links, per-attempt activity spans, chunked tool reads (page sections)
- [x] **M6 Benchmarks + write-up** (done 2026-11-18; EVIDENCE E22–E24, ADR-0019,
  [WRITEUP.md](WRITEUP.md)): starts/sec, dispatch p50/p99, recovery time, shard scaling;
  acceptance-gate command (1,000 agent workflows, random worker kills, final report).
  - [x] `cmd/bench`: starts/s with C clients, activity dispatch latency (server-stamped
    `visible_at` → `dispatched_at`), end-to-end latency, throughput vs shards; FULL vs
    NORMAL (E22)
  - [x] recovery time after worker kills re-measured at HEAD (E22, via `cmd/chaos`)
  - [x] `cmd/agentgate`: 1,000 research-agent workflows through the real provider client
    against a fake OpenAI-compatible server, worker kills and crash hooks; checks LLM
    calls billed at most once, ledger ≥ billed, publish exactly once iff approved,
    verify + replay (ADR-0019, E23: 3 seeds pass)
  - [x] `research-agent drill`: real-model runs hard-killed at plan, tool, synthesis and
    approval (E24)
  - [x] found and fixed by the benchmark: client kept 2 idle connections per host,
    exhausting ephemeral ports under concurrency (E22)
  - Deferred: sticky workflow caches, commit batching across workflows (done in M7),
    Postgres backend, multi-machine benchmarks, measuring the epoch-check cost
    (done in M8), streaming LLM calls (done in M9).
- [x] **M7 Group commit** (done 2026-11-18; ADR-0020, EVIDENCE E25): concurrent
  transactions on a shard share one `BEGIN IMMEDIATE … COMMIT`, each under its own
  savepoint, so they share one fsync.
  - [x] committer per shard, no timer, `MaxBatch` 128; errors, panics and cancelled
    calls isolated per caller; on by default, `-group-commit=false` to opt out
  - [x] `GET /v1/admin/store` commit counters (batches, transactions, size histogram);
    `bench` reports commits/s and mean batch per point
  - [x] A/B on the M6 benchmarks, crash tests re-run with it on (E25)
  - Deferred: picking the shard count from measured batch sizes (fewer shards win on
    one disk, E25), an adaptive wait to grow batches at low load.
- [x] **M8 Fewer fsyncs per workflow** (done 2026-11-19; ADR-0021, EVIDENCE E26):
  - [x] transactions counted per server operation, and per shard the commits that
    wrote nothing; `bench` reports transactions, writes and fsyncs per workflow
  - [x] leases and heartbeats commit without fsync (`Store.TxRelaxed`), with a
    per-boot lease-token floor; 23 → 12 fsyncs per 5-activity workflow
  - [x] cost of the fencing check measured (20 µs CPU per transaction, E26)
  - Deferred: merging "complete activity" with the next workflow task's lease (eager
    dispatch); a power-cut test rig for ADR-0021.
- [x] **M9 Model calls heartbeat and stream** (done 2026-11-19; ADR-0022, EVIDENCE E27):
  - [x] research agent sets a heartbeat timeout on model calls (default 10 s): a killed
    worker's call is retried in 8–9 s instead of ~60 s (E27, real model)
  - [x] `openrouter.Provider.Stream`: SSE responses, tool-call deltas, usage; a stall
    timeout aborts a call that makes no progress (outcome unknown, reservation kept)
  - [x] `agentgate` streams and injects provider stalls; 3 × 1,000 workflows pass
  - Deferred: streaming tokens to a user, keeping partial output of a stalled call.
- [x] **M10 Sticky workflow caches** (done 2026-11-19; ADR-0023, EVIDENCE E28):
  - [x] `workflow.Execution` (Start / Continue): a run's coroutines stay alive between
    workflow tasks; Continue gives the same commands as a full replay (property test)
  - [x] the server sends a worker only the history tail of runs it holds; a worker
    without the run fetches the full history (lease-checked)
  - [x] worker LRU cache (default 1,000 runs; a Group shares one); counters on
    `/v1/admin/store`, `Worker.StickyStats`, `bench -sticky-cache`, chaos report
  - [x] events per workflow task 3 instead of up to ~300; 1.9–3.5× throughput when
    fsync is not the bottleneck; crash tests pass with the cache on (E28)
  - Deferred: routing a run's tasks to the worker that holds it (hit rate falls to about
    1/workers on a shared queue, E28); memory per cached run is not measured.
- [x] **M11 Postgres backend** (done 2026-11-19; ADR-0024, EVIDENCE E29):
  - [x] `store.Postgres`: one schema per shard, the SQLite tables, one writer connection
    per shard (same transaction semantics), group commit shared with SQLite
  - [x] relaxed commits via `synchronous_commit=off`; the lease-token floor rises on
    every writer reconnect; fencing with advisory locks (tested on both backends)
  - [x] `-postgres` on server, verify, bench and chaos; the store tests and the
    integration suite run on Postgres
  - [x] crash tests on Postgres, including killing Postgres itself (E29)
  - Deferred: cluster mode on Postgres; concurrency inside a shard (SERIALIZABLE with
    retries); a Linux host for the database.

Product roadmap (2026-11-24). M1–M11 built the engine; M12 onward make it something
another team can install, operate and build on, in order of what blocks adoption first.

- [x] **M12 Ship it** (done 2026-11-24; ADR-0025, EVIDENCE E30): someone else can install it and run it on a network.
  - [x] module path `github.com/kaushik-3009/tenacity`
  - [x] API keys with client, worker and admin roles (`tenacity keygen`, `-auth-keys`);
    clients read `$TENACITY_API_KEY`; non-loopback listening needs keys or `-insecure`
  - [x] TLS in the server (`-tls-cert`, `-tls-key`); clients trust `$TENACITY_CA_FILE`
  - [x] `tenacity dev` (server + example worker in one process), `health`, `version`
  - [x] `examples/starter`: the smallest program to copy
  - [x] Dockerfile (static, distroless, non-root), docker-compose with Postgres,
    CI (fmt, vet, staticcheck, tests, image smoke test), release workflow (binaries for
    five platforms, multi-arch image on ghcr.io)
  - Deferred: auth and TLS in cluster mode, key expiry and live reload, per-queue scopes.
- [x] **M13 Web console** (done 2026-11-24; ADR-0026, EVIDENCE E31): served by the
  server at `/ui/`, built only on the public `/v1` API, behind the same keys.
  - [x] runs list: status filters with counts, search, live refresh
  - [x] run page: activity timeline (attempts, failures, timers, signals), event log
    with raw JSON, result or failure, model usage from history
  - [x] pending approvals with Approve / Reject and a note; a generic signal form
  - [x] start form; System page (shards, sticky caches, leased tasks) for admin keys
  - [x] key prompt on 401 (key kept per tab), strict CSP, text-only rendering (tested)
  - Deferred: cancel and terminate (no API yet, done in M16), a compressed time axis for runs
    with long waits, streaming instead of polling, dollar budgets on the run page.
- [x] **M14 Workflow versioning** (done 2026-11-24; ADR-0027, EVIDENCE E32):
  `workflow.GetVersion` markers so old runs keep replaying on old branches while new
  runs take new code.
  - [x] `RecordMarker` command / `MarkerRecorded` event, checked by the replay matcher
  - [x] `GetVersion` with `DefaultVersion`, recorded once per change per run, also on
    the sticky-cache path
  - [x] unsupported version parks the run (`UnsupportedVersion` task failure) until a
    worker that supports it polls
  - [x] `replay -check` counts runs per version and flags `UNSUPPORTED_VERSION`
  - [x] markers in the debugger timeline, the console event log and traces
  - Deferred: worker build IDs and routing old runs to old workers, `SideEffect` on
    the same markers.
- [x] **M15 Providers and tools** (done 2026-11-25; ADR-0028, EVIDENCE E33): native
  Anthropic and OpenAI providers next to OpenRouter, tool-calling loops as a helper,
  MCP tools as activities.
  - [x] `sdk/agent/anthropic` on the official Go SDK: streaming with stall detection,
    thinking blocks sent back unchanged, refusal fallbacks on by default, SDK retries
    off, error classes for the budget
  - [x] `sdk/agent/openai` (the OpenAI-format client with `max_completion_tokens`)
  - [x] `agent.RunTools`: model and tool calls as steps, concurrent tools per turn,
    tool errors back to the model, `RequireApproval` tools wait for a human
  - [x] `sdk/agent/mcp`: stdio and streamable-HTTP servers; tool list recorded in
    history; idempotency key in `_meta`; dead stdio servers restarted
  - [x] `examples/toolagent`; live run on a real model through OpenRouter
  - Deferred: a live run against the Anthropic and OpenAI APIs (no keys here), MCP
    resources and prompts, per-model prices for fallback attempts.
- [x] **M16 Operations** (done 2026-11-25; ADR-0029, EVIDENCE E34): Prometheus metrics,
  live OpenTelemetry export from the server, cancel and terminate, retention of closed
  runs.
  - [x] cancel: `WorkflowCancelRequested` result event; `workflow.ErrCanceled` from
    blocking calls, `WithoutCancel` for clean-up, `CANCELED` status
  - [x] terminate: `WorkflowTerminated`, run closed with its tasks and timers in one
    transaction, `TERMINATED` status; heartbeating activities stop
  - [x] retention: closed runs deleted with their history after `-retention`,
    oldest first, 200 per transaction; open runs never
  - [x] `GET /metrics` (Prometheus text format): runs, tasks, attempts, leases,
    timers, store transactions, dispatch-latency histogram, trace exports
  - [x] `-otlp-endpoint`: each closed run's trace posted to a collector, batched,
    bounded queue, never blocking the server
  - [x] CLI `cancel` and `terminate`, a "Stop this run" panel in the console
  - Deferred: telling activities about a cancel (heartbeat reply), archiving
    before deletion, trace export in cluster mode, streaming spans of open runs.
- [x] **M17 Schedules and child workflows** (done 2026-11-25; ADR-0030, EVIDENCE E35):
  child workflows across shards, continue-as-new for long-lived agents, cron and
  interval schedules.
  - [x] continue-as-new: `WorkflowContinuedAsNew`, `CONTINUED_AS_NEW` status, next run
    in the same transaction; unseen signals re-run the task; `HistoryLength`
  - [x] child workflows: `ExecuteChildWorkflow`, `ChildWorkflowError`; results are
    result events; parent reference on the child run
  - [x] transfer tasks: durable cross-shard outbox, idempotent steps, backoff, reaper
  - [x] schedules: cron (5 fields, UTC) or `every`; skip or allow overlap; pause,
    trigger, delete; deterministic run IDs per fire
  - [x] CLI `schedule`, console Schedules page and related-runs panel, metrics, traces
  - Deferred: children and schedules in cluster mode, parent-close policies,
    back-filling missed fires, time zones in cron.
- [x] **M18 TypeScript SDK** (done 2026-11-25; ADR-0031, EVIDENCE E36): workers and
  clients in TypeScript over the same HTTP API, checked against the Go SDK's replay tests.
  - [x] `sdk-ts/`: client (failover, API keys, schedules), worker (pollers, heartbeats,
    start-to-close, stale leases), workflow runtime on `async`/`await` with history-order
    delivery, the Go SDK's matching and divergence messages, cancel, versions, children,
    continue-as-new
  - [x] the Go SDK's replay tests ported; worker tests against a fake server
  - [x] cross-SDK conformance: live histories recorded from both workers, each replayed
    task by task by both SDKs, with negative controls
  - [x] `GET /v1/workflows/{id}/history?run_id=`; `replay -check` replays every run of a
    continue-as-new chain (it re-read the latest run before)
  - Deferred: sticky caches, a sandbox for workflow code, an npm build with declaration
    files, the agent layer (`sdk/agent`) in TypeScript.

## 11. Open questions

* ~~Continue-as-new for unbounded histories (long-lived agents)~~: resolved in M17 (ADR-0030).
