# Tenacity TypeScript SDK

The SDK provides workers, clients and workflows in TypeScript. They talk to the same HTTP
API as the Go SDK and replay the same histories (ADR-0031).

* **No dependencies and no build step.** Node 23.6 or newer runs the `.ts` files
  directly (built-in type stripping).
* **Interchangeable with Go workers.** A Go worker and a TypeScript worker can serve the
  same task queue for the same workflow types. Each can replay the other's histories,
  which the conformance tests check on recorded runs.

```ts
import { Client, Worker } from "@tenacity/sdk"; // or "./src/index.ts" in this repo
import type { ActivityFn, WorkflowFn } from "@tenacity/sdk";

const Greeting: WorkflowFn<string, string> = async (ctx, name) => {
  const g = await ctx.executeActivity<string>("Greet", name);
  return ctx.executeActivity<string>("Shout", g);
};
const Greet: ActivityFn<string, string> = (_ctx, name) => "Hello, " + name;
const Shout: ActivityFn<string, string> = (_ctx, s) => s.toUpperCase() + "!";

const client = new Client("http://127.0.0.1:7233"); // API key from $TENACITY_API_KEY
const worker = new Worker(client, { taskQueue: "default" })
  .registerWorkflow("Greeting", Greeting)
  .registerActivity("Greet", Greet)
  .registerActivity("Shout", Shout);

const stop = new AbortController();
process.once("SIGINT", () => stop.abort());
void worker.run(stop.signal);

await client.start("hello-1", "Greeting", "Ada");
console.log(await client.result("hello-1")); // "HELLO, ADA!"
```

The example worker serves every example workflow (`Greeting`, `FanOut`, `Flaky`,
`Reminder`, `GreetAll`, `Countdown`) against a running server:

```bash
tenacity dev -no-worker &                  # or any server
node examples/worker.ts                    # $TENACITY_SERVER, default http://127.0.0.1:7233
tenacity start -type GreetAll -input '["Ada","Bob"]' -wait
```

## Workflow API

Workflow code is an `async (ctx, input) => result` function. The runtime settles every
promise `ctx` returns in history order, so ordinary `await`, `Promise.all` and loops
are deterministic.

| Call | What it does |
|---|---|
| `ctx.executeActivity(name, input)` | Runs an activity. The returned promise rejects with `ActivityError` once retries are exhausted. |
| `ctx.withActivityOptions({ startToCloseTimeoutMs, heartbeatTimeoutMs, retry })` | Returns a context whose activities use these options. |
| `ctx.sleep(ms)` | A durable timer. |
| `ctx.signal(name).receive()`, `.tryReceive()`, `.length` | Signals sent with `client.signal`. |
| `ctx.condition(() => bool, timeoutMs?)` | Waits until the predicate holds. It returns `false` on timeout. |
| `ctx.executeChild(type, input, { workflowId })` | Starts a child workflow (ADR-0030). It rejects with `ChildWorkflowError`. |
| `ctx.continueAsNew(input)` | Closes the run as `CONTINUED_AS_NEW` and starts a fresh run. |
| `ctx.getVersion(changeId, min, max)` | Lets code change while runs are open (ADR-0027). |
| `ctx.isCanceled`, `ctx.withoutCancel()` | Cancellation (ADR-0029). Cancelled steps reject with `CanceledError`. |
| `ctx.now()`, `ctx.info`, `ctx.historyLength`, `ctx.isReplaying`, `ctx.log` | Workflow time, run info, history length, replay state and logging. |

**How a throw ends a run.**

* Most thrown errors fail the run. Use `ApplicationFailure` to set the failure type.
* A `CanceledError` anywhere in the cause chain closes the run as `CANCELED`.
* A `TypeError` or similar programming error fails the **workflow task** instead, like
  a panic in Go. The run waits for fixed code.

Workflow code must await only `ctx` promises. Never `fetch`, `setTimeout`, `Date.now()`
or `Math.random()`: do those in activities.

Activities are `(ctx, input) => result` functions. They may be sync or async.

* `ctx.signal` aborts on the start-to-close timeout or when the lease is lost.
* `ctx.info` carries the attempt and the idempotency key.
* `nonRetryable(msg)` fails without retrying.

## Tests

```bash
node --test "test/**/*.test.ts"     # replay ports, worker, cross-SDK conformance
npm run typecheck                    # needs typescript and @types/node
```

* **`test/replay.test.ts`** ports the Go SDK's replay, cancel, child and version tests.
* **`test/conformance.test.ts`** replays `test/fixtures/go.json` and `ts.json`. These are
  histories from live runs of each SDK's worker, re-recorded with:

  ```bash
  node test/conformance/record.ts <server-url> <go|ts> test/fixtures/<origin>.json
  ```

  The Go side of the same check is `examples/conformance_test.go`.

**Differences from the Go SDK:**

* **No sticky cache.** Every task replays the full history.
* **Results that arrive in the same task resume in history order.** Go resumes them in
  coroutine-creation order. A "first of several" race can therefore pick a different
  winner in each SDK, so such a workflow type should be served by one SDK only.
