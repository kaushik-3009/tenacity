# ADR-0031: TypeScript SDK

Status: Accepted (2026-11-25)

## Context
Many agent teams write TypeScript. Workers and clients only need the HTTP API
(ADR-0005), so a second SDK needs no server changes. Its hard part is the workflow
runtime. It must replay history the way the Go SDK does (ADR-0004), including:
* delivering results in the batches each task saw (`seen_event_id`);
* the same matching rules and divergence reasons;
* cancellation (ADR-0029), versioning (ADR-0027), children and continue-as-new
  (ADR-0030).

Otherwise a run would behave differently depending on which SDK replays it.

The Go runtime runs workflow code as coroutines on goroutines and passes control
explicitly. JavaScript has no threads to park, but it has `async`/`await`.

## Decision
1. **A zero-dependency package in `sdk-ts/`.** It contains:
   * a client;
   * a worker (workflow and activity pollers);
   * a workflow runtime;
   * the activity API;
   * TypeScript twins of the example workflows.

   It runs as TypeScript directly on Node 23.6 or newer (built-in type stripping),
   so it needs no build step and no npm install to use or test. The code uses only
   erasable syntax.
2. **Workflow code is an `async` function over a `WorkflowContext`.**
   * `executeActivity`, `sleep`, `executeChild`, `signal(name).receive()` and
     `condition(fn, timeout)` return promises.
   * The runtime alone decides when each promise settles: when history delivers
     its result event.
   * Ordinary combinators work and stay deterministic (`Promise.all`, `race`,
     `for … await` over futures).
3. **How a workflow task runs.** For each recorded task:
   * deliver the results up to its `seen_event_id` by settling promises, in
     history order;
   * apply a cancel request to every cancelable wait still open (so a result in
     the same batch wins, as in Go);
   * let the code run until nothing can progress. That means draining microtasks
     (one `setImmediate` turn), then waking waiters (`condition`, `receive`) in
     the order they started waiting, draining after each;
   * compare the commands with the recorded ones.

   This is a port of `execution.go`. `diff`, the reasons and the messages are the
   same; a test pins one message to be byte-identical to Go's.
4. **What a throw from workflow code means.**
   * Most thrown values fail the run, like a returned error in Go. Their message
     is used, and `ApplicationFailure` sets the type.
   * A `CanceledError` anywhere in the `cause` chain closes it as `CANCELED`.
   * `ctx.continueAsNew()` throws a `ContinueAsNew`.
   * Programming errors (`TypeError`, `ReferenceError`, `RangeError`, …),
     `VersionError` and throws inside a condition are treated like Go panics:
     they fail the *workflow task*, so the run waits for fixed code.
   * A `VersionError` or panic is recorded on the execution, so the task fails
     even if the code catches it.
5. **Cross-SDK conformance on live histories.**
   * `test/conformance/record.ts` runs 8 scenarios against a live server, first
     with the Go worker and then with the TypeScript worker:
     * sequence;
     * fan-out;
     * retries;
     * a non-retryable failure;
     * children;
     * continue-as-new;
     * cancel;
     * terminate.

     It writes every run's history, each run of a chain included, to
     `sdk-ts/test/fixtures/{go,ts}.json`.
   * Both SDKs replay both files, the Go side in `examples/conformance_test.go`.
     For each run:
     * the whole history must replay;
     * every recorded task, replayed from exactly the events it saw, must issue
       exactly the commands recorded for it.
   * Each side also has a negative control: a changed twin must be caught.
   * The Go SDK's replay unit tests are ported one-to-one (`test/replay.test.ts`).
6. **`GET /v1/workflows/{id}/history?run_id=`** serves any run of a workflow.
   * Recording a continue-as-new chain needs it.
   * It also fixes `tenacity replay -check`. That command fetched each listed
     run's history by workflow ID, which returns the latest run, so it replayed
     the last run of a chain once per run in it and never the earlier runs. It
     now replays each listed run's own history.

## Consequences
* A TypeScript worker and a Go worker can serve the same task queue for the same
  workflow types. The conformance fixtures show that a history written by either
  replays task by task under the other, for the example workflows.
* Determinism in TypeScript relies on discipline, as in Go. Workflow code must
  not await anything but context promises: no `fetch`, no `setTimeout`, no
  `Date.now` (use `ctx.now()`) and no `Math.random`. An await on a real I/O
  promise resolves outside the runtime's drain and can change command order. The
  runtime does not sandbox or patch globals.
* **Two SDKs, two kinds of concurrency.** When several results arrive in one
  task:
  * Go wakes coroutines in creation order;
  * TypeScript resumes continuations in history order.

  Each is deterministic. But a "first of several" race written in each language
  can pick differently when both results land in one batch, so a workflow type
  must not be served by both SDKs if it races like that. The example twins await
  in index order so that they match on failure paths too.
* Cancellation is bound to the context that *started* a step. A promise created
  on a cancelable context rejects on cancel even if it is awaited later through
  `withoutCancel()`. In Go, cancellation is bound to the `Get` call.
* **No sticky cache.** Every workflow task replays the full history. That costs
  CPU on long histories (E28 measured up to 3.5× for Go). The worker polls
  without `sticky`, so the server sends full histories, and a tail is handled by
  fetching the rest.
* Node's type stripping checks syntax only, so types are checked separately:
  `npm run typecheck` (TypeScript 5.9 with `@types/node` 24) runs in CI and passes
  with strict settings (E36). It is a development dependency only; using the SDK
  still needs no install.

## Alternatives
* **Run workflow code in a separate isolate (`vm` or worker threads) with patched
  `Date` and `Math.random`**, as Temporal's TypeScript SDK does. It is safer
  against accidental non-determinism, but it adds bundling and a much larger
  runtime. That could be added later behind the same API.
* **Generators instead of async functions** (`yield ctx.activity(…)`). They give
  exact control of the interleaving, but the code is less idiomatic, and helpers
  such as `Promise.all` would need runtime versions.
* **Compiling to JavaScript and publishing to npm.** It is deferred: running the
  TypeScript directly needs no toolchain today. A build would add `tsc` and
  declaration files.
* **Conformance from hand-built histories only.** The ported unit tests cover the
  rules. Live fixtures recorded from both workers additionally prove that real
  server histories are interchangeable.
