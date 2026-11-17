# ADR-0004: Deterministic replay via coroutines and command/event matching

Status: Accepted (2026-11-17)

## Context
Workflow state lives in local variables and the call stack of user code. To recover it on
another machine we either (a) snapshot the stack (not possible in Go), (b) make users write
explicit state machines (bad ergonomics), or (c) **re-execute** the code and feed it recorded
results. Option (c) only works if the code makes the same calls in the same order every time.

## Decision
* **Re-execution (event sourcing of control flow)**, as in Temporal/Cadence/Durable Functions.
* **Cooperative coroutine scheduler** in the SDK: the workflow function and any `wf.Go`
  children run as goroutines, but exactly one is unblocked at a time. The dispatcher resumes
  coroutines in creation order until all are blocked on futures. This makes command order a
  pure function of (code, history), even with concurrency inside the workflow.
* **Commands carry a sequence number** `seq` assigned in order of issue. Each command event
  in history (`ActivityScheduled`, `TimerStarted`, `MarkerRecorded`, terminal) carries the `seq`
  it was issued with.
* **Matching rule during replay**: the k-th command issued must equal the k-th recorded
  command event on `(kind, seq, name, sha256(input))`. Any mismatch, or code finishing while
  recorded commands remain, or code issuing a command where history has a terminal event, is a
  `NonDeterminismError`.
* **On mismatch: fail the workflow task, don't advance the run.** The error includes a diff:

  ```
  non-determinism in run 0193...  at seq=3
    history : ActivityScheduled name="search" input_sha=9f2c…  (event 7)
    replayed: ActivityScheduled name="search_v2" input_sha=9f2c…
  ```
  The run stays RUNNING with a visible `last_workflow_task_failure`, so a deploy rollback
  un-sticks it. Auto-failing the run would turn a bad deploy into mass data loss.

## Why hash the input?
Comparing inputs catches the subtle bug where code computes a different prompt on replay
(e.g. it iterated a Go map, whose order is random). Storing the hash in the match key, not
the full input, keeps the comparison cheap. The full input is in the event for the debugger.

## Known limitations (defend these honestly)
* Go can't stop workflow code from calling `time.Now`, `rand`, global state, or real I/O.
  Replay detection catches those calls only if they change the *commands*. A non-deterministic
  value that only changes a log line goes unnoticed, which is harmless by definition.
* Code changes to running workflows need versioning (`wf.GetVersion`, a marker event).
  Planned for M5; until then, changing workflow code with live runs is unsupported, and the
  error above says so.
* Full-history replay per workflow task is O(history) per step, so O(n²) over a run. Fine for
  agent workflows (tens to hundreds of steps); sticky caching is a measured M6 optimisation.
