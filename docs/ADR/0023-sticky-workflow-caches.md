# ADR-0023: Sticky workflow caches

Status: Accepted (2026-11-19)

## Context
Before M10, every workflow task carried the run's full history, and the worker replayed
the workflow function from the first event to produce the next commands. For a chain of
n activities, task k replays k−1 completed steps, so a run costs O(n²) in events sent
and in replay work. Agent loops are exactly this shape: long sequences of model and tool
calls.

The workflow SDK already ran workflow code as a coroutine that blocks on each future.
Nothing forced it to throw that coroutine away after a task, except that the next task
might go to a different worker, or arrive after a crash.

## Decision
1. **Resumable executions (`sdk/workflow`).** `Start` replays a history and leaves the
   coroutines alive at the point where they are waiting. `Continue` takes the events
   after the last one the execution saw and runs it forward. `ReplayWith` is now
   `Start` then `Close`.

   `Continue` accepts a tail only if it starts at `LastEventID()+1` and contains exactly
   one `WorkflowTaskCompleted`, the one this execution produced (its `SeenEventID` is
   `LastEventID()`), whose recorded commands match the commands the execution sent.
   Anything else returns `ErrStale` and closes the execution. A property test checks
   that `Continue` returns the same commands as a full replay (6 workflow shapes ×
   60 seeds).
2. **The server remembers who has the run (in memory).** After a recorded workflow-task
   completion, the service stores `runID → {worker, seenEventID}`. When the same worker
   leases that run's next workflow task and its poll says `sticky: true`, the task
   carries only the events after `seenEventID`, with `history_start` set to the first
   one's ID. Any other worker gets the full history. The entry is dropped when the run
   closes or a completion is rejected.
3. **The worker keeps executions in an LRU** (`Options.StickyCacheSize`, default 1,000;
   negative turns it off and the poll stops saying `sticky`). An execution is taken out
   of the cache while a task uses it, and put back only after the server accepted the
   completion. It is closed when evicted, replaced, finished, or when the worker stops.
4. **Fallback when a tail cannot be used.** A worker that was sent a tail but has no
   matching execution (evicted, restarted, or `Continue` said stale) fetches the full
   history with `POST /v1/tasks/workflow/history`. That call is lease-checked like a
   completion, and a failed fetch drops the task (the lease expires and the task is
   retried) instead of failing the workflow.
5. **Counters.** `GET /v1/admin/store` reports tail and full tasks and the events in
   each, and history fetches. `Worker.StickyStats()` reports hits, replays, stale
   executions, fetches, and time spent producing commands. `bench -sticky-cache` sets
   the bench worker's cache size.

## Why correctness does not depend on the cache
* The server's map is only a hint about which worker to send a tail to. Losing it
  (restart, shard moved to another node) means full histories, never wrong ones.
* A wrong hint is caught by the worker. If the run moved on without this worker (another
  worker completed tasks in between), the tail contains other completions, `Continue`
  returns `ErrStale`, and the worker replays the full history.
* Commands produced from a cached execution go through the same completion path as
  before: lease token, seen-event check, and the server's own command matching.
* A cached execution is used by one task at a time (take, then put).

## What changes for non-determinism
A cached execution keeps running the code it was started with. A deploy restarts the
worker process, which empties the cache, so the new code replays the full history and
non-determinism is detected as before (F6, the replay gate of E21). A rolling deploy
works the same way: a run whose next task goes to a new worker gets the full history.

What a cache can hide: workflow code that is non-deterministic *within one process*
(reads a global, the wall clock, a map's order) and does not diverge until a replay. A
cached run never replays, so such a bug shows up only after an eviction or a restart.
`StickyCacheSize: -1` turns the cache off, and `tenacity replay -check` still replays
recorded histories as a deploy gate. `TestNonDeterminismBlocksRun` changes the code
inside one process to simulate a deploy, so it runs without the cache.

## Consequences
* Measured in EVIDENCE E28:
  * events sent per workflow task fall from 16 / 76 / 298 to about 3 (10 / 50 / 200
    steps);
  * worker execute time per task stays at about 0.02 ms instead of growing with the
    history;
  * at `synchronous=FULL` throughput does not change, because fsync sets the pace;
  * with fsync removed, throughput rises 1.9× (50 steps) and 3.5× (200 steps);
  * the crash tests pass with the cache on.
* Memory: each cached run holds its goroutines and its in-memory state. 1,000 runs is
  the default bound; the bench and tests do not measure memory per run.
* Workers do not get tasks routed *to* them. The task goes to whichever worker polls
  first, and only that worker's own runs get a tail. With many workers polling one
  queue, the hit rate falls toward 1/workers. Routing a run's tasks to its sticky
  worker first (a per-worker queue with a timeout, as other engines do) is deferred.
