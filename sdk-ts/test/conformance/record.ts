// Records conformance fixtures: runs a fixed set of example scenarios on a
// live server whose "default" queue is served by one SDK's worker, then
// writes every run's history (each run of a continue-as-new chain too).
//
//   node test/conformance/record.ts <server URL> <origin: go|ts> <out.json>
//
// Both SDKs then replay both origins' fixtures (test/conformance.test.ts and
// examples/conformance_test.go): a history written by one SDK must replay,
// task by task, under the other (ADR-0031).

import { writeFileSync } from "node:fs";
import { Client } from "../../src/index.ts";
import type { Event, RunInfo } from "../../src/index.ts";

export interface Fixture {
  origin: string;
  workflow_id: string;
  run_id: string;
  workflow_type: string;
  task_queue: string;
  status: string;
  events: Event[];
}

const [server, origin, out] = process.argv.slice(2);
if (!server || !origin || !out) {
  process.stderr.write("usage: record.ts <server URL> <origin> <out.json>\n");
  process.exit(2);
}
const c = new Client(server);
const id = (s: string) => `${origin}-${s}`;

await c.start(id("greeting"), "Greeting", "Ada");
await c.start(id("fanout"), "FanOut", 4);
await c.start(id("flaky"), "Flaky", { fail_times: 2 });
await c.start(id("flaky-fatal"), "Flaky", { fail_times: 0, non_retrying: true });
await c.start(id("greetall"), "GreetAll", ["Ada", "Bob", "Cy"]);
await c.start(id("countdown"), "Countdown", 4);
await c.start(id("reminder-canceled"), "Reminder", "Ada");
await c.start(id("reminder-terminated"), "Reminder", "Bob");

// Stop the reminders once their timers are recorded.
async function untilTimer(wf: string): Promise<void> {
  for (let i = 0; i < 200; i++) {
    const h = await c.history(wf);
    if (h.events.some((e) => e.type === "TimerStarted")) return;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`${wf}: no timer after 10 s`);
}
await untilTimer(id("reminder-canceled"));
await c.cancel(id("reminder-canceled"), "conformance");
await untilTimer(id("reminder-terminated"));
await c.terminate(id("reminder-terminated"), "conformance");

const want: Record<string, string> = {
  greeting: "COMPLETED",
  fanout: "COMPLETED",
  flaky: "COMPLETED",
  "flaky-fatal": "FAILED",
  greetall: "COMPLETED",
  countdown: "COMPLETED",
  "reminder-canceled": "CANCELED",
  "reminder-terminated": "TERMINATED",
};
const signal = AbortSignal.timeout(60_000);
for (const [name, status] of Object.entries(want)) {
  const info = await c.waitForClose(id(name), { intervalMs: 100, signal });
  if (info.status !== status) throw new Error(`${id(name)}: ${info.status}, want ${status}`);
}

const runs: RunInfo[] = await c.list({ limit: 500 });
const fixtures: Fixture[] = [];
for (const r of runs.sort((a, b) => (a.workflow_id + a.created_at).localeCompare(b.workflow_id + b.created_at))) {
  if (r.status === "RUNNING") throw new Error(`${r.workflow_id} still running`);
  const h = await c.history(r.workflow_id, r.run_id);
  fixtures.push({
    origin,
    workflow_id: r.workflow_id,
    run_id: r.run_id,
    workflow_type: r.workflow_type,
    task_queue: r.task_queue,
    status: r.status,
    events: h.events,
  });
}
writeFileSync(out, JSON.stringify(fixtures, null, 1) + "\n");
const counts: Record<string, number> = {};
for (const f of fixtures) counts[f.status] = (counts[f.status] ?? 0) + 1;
process.stdout.write(`recorded ${fixtures.length} runs from origin ${origin}: ${JSON.stringify(counts)}\n`);
