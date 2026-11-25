// Worker and client behaviour against a fake server (no network).

import assert from "node:assert/strict";
import { test } from "node:test";
import type { ActivityTask, WorkflowTask } from "../src/api.ts";
import { Client } from "../src/client.ts";
import { Worker, silentLogger } from "../src/worker.ts";
import { TenacityError, nonRetryable } from "../src/index.ts";
import { HB } from "./hb.ts";

interface Call {
  path: string;
  body: any;
  auth: string | null;
}

/** A fetch that records calls and answers from a handler. */
function fakeFetch(handler: (path: string, body: any) => { status: number; body?: unknown }) {
  const calls: Call[] = [];
  const f = (async (url: string | URL | Request, init?: RequestInit) => {
    const path = String(url).replace(/^https?:\/\/[^/]+/, "");
    const body = init?.body ? JSON.parse(String(init.body)) : undefined;
    calls.push({ path, body, auth: new Headers(init?.headers).get("Authorization") });
    const r = handler(path, body);
    return new Response(r.body === undefined ? null : JSON.stringify(r.body), { status: r.status });
  }) as typeof fetch;
  return { f, calls };
}

const actTask = (over: Partial<ActivityTask> = {}): ActivityTask => ({
  task_id: 7, lease_token: 3, run_id: "r", workflow_id: "w", seq: 1, activity_name: "A", input: 2,
  attempt: 1, idempotency_key: "w/r/1", start_to_close_timeout: 5e9, ...over,
});

test("client sends the API key, decodes server errors and 204 polls", async () => {
  const { f, calls } = fakeFetch((path) =>
    path.startsWith("/v1/workflows/missing") ? { status: 404, body: { code: "not_found", message: "no such workflow" } } : { status: 204 },
  );
  const c = new Client("http://a/, http://b", { apiKey: " tnc_test ", fetch: f });
  await assert.rejects(c.describe("missing"), (e: unknown) => e instanceof TenacityError && e.code === "not_found" && e.status === 404);
  assert.equal(await c.pollWorkflowTask("q", "me"), undefined);
  assert.equal(calls[0]!.auth, "Bearer tnc_test");
  assert.deepEqual(calls[1]!.body, { task_queue: "q", worker_id: "me" });
});

test("client fails over to the next server when one is unavailable", async () => {
  const seen: string[] = [];
  const f = (async (url: string | URL | Request) => {
    seen.push(String(url));
    if (String(url).startsWith("http://a")) return new Response(JSON.stringify({ code: "unavailable", message: "x" }), { status: 503 });
    return new Response(JSON.stringify({ run_id: "r1" }), { status: 200 });
  }) as typeof fetch;
  const c = new Client("http://a,http://b", { fetch: f });
  assert.equal(await c.start("w", "T", 1), "r1");
  assert.deepEqual(seen, ["http://a/v1/workflows", "http://b/v1/workflows"]);
});

test("activity results and failures are reported with the right failure fields", async () => {
  const { f, calls } = fakeFetch(() => ({ status: 200, body: {} }));
  const w = new Worker(new Client("http://s", { fetch: f }), { logger: silentLogger })
    .registerActivity("Double", (_ctx, x: number) => x * 2)
    .registerActivity("Fatal", () => {
      throw nonRetryable("bad input", { type: "Validation", details: "x" });
    })
    .registerActivity("Flaky", () => {
      throw new Error("try again");
    });
  await w.processActivityTask(actTask({ activity_name: "Double" }));
  await w.processActivityTask(actTask({ activity_name: "Fatal" }));
  await w.processActivityTask(actTask({ activity_name: "Flaky" }));
  await w.processActivityTask(actTask({ activity_name: "Nope" }));
  assert.deepEqual(calls.map((c) => [c.path, c.body]), [
    ["/v1/tasks/activity/complete", { task_id: 7, lease_token: 3, result: 4 }],
    ["/v1/tasks/activity/fail", { task_id: 7, lease_token: 3, failure: { type: "Validation", message: "bad input", details: "x", non_retryable: true } }],
    ["/v1/tasks/activity/fail", { task_id: 7, lease_token: 3, failure: { type: "ApplicationError", message: "try again" } }],
    ["/v1/tasks/activity/fail", { task_id: 7, lease_token: 3, failure: { type: "UnknownType", message: "activity not registered: Nope" } }],
  ]);
});

test("heartbeats keep running and a stale lease aborts the activity", async () => {
  let beats = 0;
  const { f, calls } = fakeFetch((path) => {
    if (path === "/v1/tasks/activity/heartbeat") {
      beats++;
      return beats < 3 ? { status: 200, body: {} } : { status: 409, body: { code: "stale_lease", message: "gone" } };
    }
    return { status: 409, body: { code: "stale_lease", message: "gone" } };
  });
  let aborted = "";
  const w = new Worker(new Client("http://s", { fetch: f }), { logger: silentLogger }).registerActivity(
    "Slow",
    (ctx) =>
      new Promise((_resolve, reject) => {
        ctx.signal.addEventListener("abort", () => {
          aborted = String((ctx.signal.reason as Error).message);
          reject(ctx.signal.reason);
        });
      }),
  );
  // heartbeat_timeout 60ms -> a beat every 20ms; the third is refused.
  await w.processActivityTask(actTask({ activity_name: "Slow", heartbeat_timeout: 60e6 }));
  assert.equal(aborted, "activity lease lost");
  assert.equal(beats, 3);
  // The failure report after losing the lease is refused too, and ignored.
  assert.equal(calls.at(-1)!.path, "/v1/tasks/activity/fail");
});

test("start-to-close timeout aborts the activity's signal", async () => {
  const { f } = fakeFetch(() => ({ status: 200, body: {} }));
  let reason = "";
  const w = new Worker(new Client("http://s", { fetch: f }), { logger: silentLogger }).registerActivity(
    "Hang",
    (ctx) =>
      new Promise((_r, reject) =>
        ctx.signal.addEventListener("abort", () => {
          reason = (ctx.signal.reason as Error).message;
          reject(ctx.signal.reason);
        }),
      ),
  );
  await w.processActivityTask(actTask({ activity_name: "Hang", start_to_close_timeout: 30e6 }));
  assert.equal(reason, "start-to-close timeout");
});

test("workflow tasks: commands, divergence and unknown types are reported", async () => {
  const { f, calls } = fakeFetch(() => ({ status: 200, body: {} }));
  const w = new Worker(new Client("http://s", { fetch: f }), { workerId: "me", logger: silentLogger }).registerWorkflow(
    "Hello",
    async (ctx, name: string) => ctx.executeActivity("Greet", name),
  );
  const task = (type: string, h: HB): WorkflowTask => ({
    task_id: 1, lease_token: 2, run_id: "run", workflow_id: "wf", workflow_type: type, task_queue: "q", attempt: 1, history: h.evs,
  });
  await w.processWorkflowTask(task("Hello", new HB().started("Ada")));
  await w.processWorkflowTask(task("Hello", new HB().started("Ada").wtc(1).sched(1, "Wave", "Ada")));
  await w.processWorkflowTask(task("Missing", new HB().started(null)));
  assert.deepEqual(calls[0], {
    path: "/v1/tasks/workflow/complete", auth: null,
    body: { task_id: 1, lease_token: 2, worker_id: "me", seen_event_id: 1, commands: [{ type: "ScheduleActivity", seq: 1, activity_name: "Greet", input: "Ada" }] },
  });
  assert.equal(calls[1]!.path, "/v1/tasks/workflow/fail");
  assert.equal(calls[1]!.body.failure.type, "NonDeterminism");
  assert.match(calls[1]!.body.failure.message, /activity name differs/);
  assert.deepEqual(calls[2]!.body.failure, { type: "UnknownType", message: "workflow type not registered: Missing" });
});

test("a workflow task sent as a tail fetches the full history", async () => {
  const full = new HB().started("Ada").wtc(1).sched(1, "Greet", "Ada").done(1, "Hello, Ada");
  const { f, calls } = fakeFetch((path) =>
    path === "/v1/tasks/workflow/history" ? { status: 200, body: { run_id: "run", events: full.evs } } : { status: 200, body: {} },
  );
  const w = new Worker(new Client("http://s", { fetch: f }), { logger: silentLogger }).registerWorkflow(
    "Hello",
    async (ctx, name: string) => ctx.executeActivity("Greet", name),
  );
  await w.processWorkflowTask({
    task_id: 1, lease_token: 2, run_id: "run", workflow_id: "wf", workflow_type: "Hello", task_queue: "q", attempt: 1,
    history: full.evs.slice(3), history_start: 4,
  });
  assert.equal(calls[0]!.path, "/v1/tasks/workflow/history");
  assert.deepEqual(calls[1]!.body.commands, [{ type: "CompleteWorkflow", result: "Hello, Ada" }]);
});

test("the worker stops polling when its signal aborts", async () => {
  const { f } = fakeFetch(() => ({ status: 204 }));
  const slow = (async (url: string | URL | Request, init?: RequestInit) => {
    await new Promise((r, reject) => {
      const id = setTimeout(r, 20);
      init?.signal?.addEventListener("abort", () => {
        clearTimeout(id);
        reject(init.signal!.reason);
      });
    });
    return f(url, init);
  }) as typeof fetch;
  const stop = new AbortController();
  const w = new Worker(new Client("http://s", { fetch: slow }), { logger: silentLogger });
  const done = w.run(stop.signal);
  setTimeout(() => stop.abort(), 50);
  await done; // resolves instead of hanging
});
