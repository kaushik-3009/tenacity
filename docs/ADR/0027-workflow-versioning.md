# ADR-0027: Workflow versioning with GetVersion markers

Status: Accepted (2026-11-24)

## Context
Workflow code is replayed against its recorded history (ADR-0002). Changing the code of a
workflow type while runs are open was therefore unsafe: adding a step changes the commands
the code issues, and every run that started on the old code fails replay with a
non-determinism error. The replay gate (`tenacity replay -check`, E21) could catch that
before a deploy, but there was no way to make the change safely, short of waiting for every
open run to finish or registering a new workflow type. Agent runs can wait days for an
approval, so "wait until they drain" is not a plan.

## Decision
1. **A new command and event: `RecordMarker` → `MarkerRecorded`.** A marker has a name
   (1–256 bytes) and a JSON value. The server stores it like any other command event; it
   has no meaning to the server. Markers take part in replay matching: on replay the code
   must issue the same marker, at the same point, with the same value, or the task fails
   with a non-determinism error.
2. **`workflow.GetVersion(ctx, changeID, minSupported, maxSupported) int`** is built on
   markers named `version/<changeID>` with value `{"version":N}`:
   * history has the marker → return the recorded version, and issue the marker again so
     the matcher checks it is still at the same point;
   * the call is reached while replaying a recorded task that has no marker → the run
     passed this point on the old code: return `DefaultVersion` (-1), record nothing;
   * the call is reached live for the first time → record `maxSupported` and return it;
   * the same changeID again in the same run → the version already chosen, nothing recorded.
3. **An unsupported version parks the run, it does not fail it.** If the run's version is
   outside `[minSupported, maxSupported]`, `GetVersion` panics with `*VersionError`. The
   worker reports the workflow task as failed with type `UnsupportedVersion`; the run stays
   `RUNNING` with that as its last task failure and is retried with backoff, so it resumes
   as soon as a worker with code that supports its version polls (a rollback, or the
   other half of a mixed fleet). Nothing in history changes.
4. **The replay gate reports versions.** `replay -check` replays each run against the new
   code, counts the runs on each version of each change, and reports runs the code no
   longer supports as `UNSUPPORTED_VERSION` (and exits non-zero). Run with
   `-status RUNNING` to see whether an old branch is still needed before deleting it.
5. **Visible everywhere history is**: the replay debugger timeline, the console's event
   log (`change review → version 1`) and OpenTelemetry traces (a span event per marker).

The life of a change:

```go
// 1. Ship the new step behind a version check. Open runs that already passed this
//    point replay as DefaultVersion; new runs (and runs that have not got here yet) get 1.
if workflow.GetVersion(ctx, "add-review", workflow.DefaultVersion, 1) == 1 {
    workflow.ExecuteActivity(ctx, "Review", draft).Get(ctx, &draft)
}
// 2. When `replay -check -status RUNNING` shows no run on "default" for add-review,
//    raise minSupported to 1 and delete the old branch:
_ = workflow.GetVersion(ctx, "add-review", 1, 1)
workflow.ExecuteActivity(ctx, "Review", draft).Get(ctx, &draft)
```

## Consequences
* A run that has not reached the change point when new code ships takes the new branch.
  That is intended (it is the point of shipping the change) and is what the
  integration test shows, but it means "started on old code" and "on the old branch" are
  not the same thing; the gate's counts are of what each run recorded.
* The `GetVersion` call itself must stay in the code (with the narrowed range) for as long
  as any run that recorded its marker may replay, because the matcher expects the marker
  command at that point. Removing the call is a non-determinism error, like removing any
  other command; the test suite covers that and moving the call.
* A version marker costs one event per change per run, recorded in the same workflow task
  as the commands that follow it. No extra round trip.
* Sticky executions (ADR-0023) are unaffected: the cached run already holds its versions,
  and a full replay of the same history agrees with it (tested).
* Markers are a general mechanism; only GetVersion uses them for now. A future
  `SideEffect` or `MutableSideEffect` would reuse the same command and event.

## Alternatives
* **A new workflow type per change** (`AgentV2`). Works today, but every caller, signal
  sender and dashboard has to know which name to use, and fixes to shared code have to be
  made twice.
* **Worker build IDs: route old runs to old workers.** Keeps old code running in old
  processes; nothing to write in workflow code. But it needs a fleet per version, the server
  has to learn routing by build, and a bug fix cannot reach old runs. A good later addition,
  not a replacement.
* **Patch flags without a version number** (a boolean "patched" marker). Simpler for the
  common case, but cannot express a third version of the same change; `GetVersion` with
  `maxSupported = 1` is the same thing.
* **Fail the run on an unsupported version.** Loses a run that a rollback would have
  saved; parking it is cheap and visible (`last_task_failure`).
