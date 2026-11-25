// TypeScript twins of the Go example workflows (examples/examples.go). Same
// names, same steps, same inputs: a run started by either SDK's worker can be
// replayed by the other, which the conformance tests check (ADR-0031).

import type { ActivityFn, WorkflowFn } from "../src/index.ts";
import { CanceledError, Worker, nonRetryable } from "../src/index.ts";

// Greeting runs two activities in sequence.
export const Greeting: WorkflowFn<string, string> = async (ctx, name) => {
  const g = await ctx.executeActivity<string>("Greet", name);
  return ctx.executeActivity<string>("Shout", g);
};

export const Greet: ActivityFn<string, string> = (_ctx, name) => "Hello, " + name;
export const Shout: ActivityFn<string, string> = (_ctx, s) => s.toUpperCase() + "!";

export interface FlakyInput {
  fail_times: number;
  non_retrying?: boolean;
}

// Flaky demonstrates retries with backoff: FlakyOp fails fail_times times.
export const Flaky: WorkflowFn<FlakyInput, string> = async (ctx, input) => {
  const c = ctx.withActivityOptions({
    startToCloseTimeoutMs: 10_000,
    retry: { initialIntervalMs: 100, backoffCoefficient: 2, maximumIntervalMs: 1000, maximumAttempts: 5 },
  });
  const attempts = await c.executeActivity<number>("FlakyOp", input);
  return `succeeded on attempt ${attempts}`;
};

// FlakyOp fails until attempt > fail_times, deterministically.
export const FlakyOp: ActivityFn<FlakyInput, number> = (ctx, input) => {
  if (input.non_retrying) throw nonRetryable("permanent failure");
  if (ctx.info.attempt <= input.fail_times) {
    throw new Error(`transient failure on attempt ${ctx.info.attempt} (key ${ctx.info.idempotencyKey})`);
  }
  return ctx.info.attempt;
};

// FanOut squares 1..n in parallel and sums the results, awaiting them in
// order like the Go version (so a failure closes the run at the same step).
export const FanOut: WorkflowFn<number, number> = async (ctx, n) => {
  const futures = Array.from({ length: n }, (_, i) => ctx.executeActivity<number>("Square", i + 1));
  let sum = 0;
  for (const f of futures) sum += await f;
  return sum;
};

export const Square: ActivityFn<number, number> = (_ctx, x) => x * x;

// Reminder waits an hour on a durable timer, then greets name. Cancelled,
// it records a note on a context that ignores the cancel and stops as
// CANCELED (ADR-0029).
export const Reminder: WorkflowFn<string, string> = async (ctx, name) => {
  try {
    await ctx.sleep(3600_000);
  } catch (err) {
    if (!(err instanceof CanceledError)) throw err;
    const clean = ctx.withoutCancel();
    const note = await clean.executeActivity<string>("Greet", `${name} (reminder canceled: ${ctx.cancelReason})`);
    ctx.log("reminder canceled", { note });
    throw err;
  }
  return ctx.executeActivity<string>("Greet", name);
};

// GreetAll runs a Greeting child workflow per name, all at once, and
// collects the results in order (ADR-0030).
export const GreetAll: WorkflowFn<string[], string[]> = async (ctx, names) => {
  const futures = names.map((n) => ctx.executeChild<string>("Greeting", n));
  const out: string[] = [];
  for (const f of futures) out.push(await f);
  return out;
};

// Countdown counts down from n, one second per step, continuing as a new
// run every 3 steps (ADR-0030). The last run returns "liftoff".
export const Countdown: WorkflowFn<number, string> = async (ctx, n) => {
  for (let i = 0; i < 3; i++) {
    if (n <= 0) return "liftoff";
    await ctx.sleep(1000);
    n--;
  }
  return ctx.continueAsNew(n);
};

/** Registers every example workflow and activity. */
export function register(w: Worker): Worker {
  return w
    .registerWorkflow("Greeting", Greeting)
    .registerActivity("Greet", Greet)
    .registerActivity("Shout", Shout)
    .registerWorkflow("Flaky", Flaky)
    .registerActivity("FlakyOp", FlakyOp)
    .registerWorkflow("FanOut", FanOut)
    .registerActivity("Square", Square)
    .registerWorkflow("Reminder", Reminder)
    .registerWorkflow("GreetAll", GreetAll)
    .registerWorkflow("Countdown", Countdown);
}
