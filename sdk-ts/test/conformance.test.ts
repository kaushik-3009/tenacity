// Cross-SDK conformance (ADR-0031): histories recorded from live runs of the
// Go worker (fixtures/go.json) and of this SDK's worker (fixtures/ts.json),
// replayed with this SDK's example workflows. The Go twin of this test,
// examples/conformance_test.go, replays the same files with the Go code.
//
// For each run: the whole history replays without divergence, and every
// recorded workflow task, replayed from exactly the events it saw, issues
// exactly the commands history recorded for it.

import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import { test } from "node:test";
import type { Command, Event } from "../src/api.ts";
import { EVENT_COMMAND, eventTypeFor } from "../src/api.ts";
import { jsonText, replay } from "../src/replay.ts";
import type { WorkflowFn } from "../src/workflow.ts";
import { Countdown, FanOut, Flaky, GreetAll, Greeting, Reminder } from "../examples/examples.ts";
import type { Fixture } from "./conformance/record.ts";

const workflows: Record<string, WorkflowFn> = { Greeting, FanOut, Flaky, GreetAll, Countdown, Reminder };

/** The fields both SDKs must agree on, for a command event or a command. */
function project(type: string, x: Event | Command): Record<string, unknown> {
  const p: Record<string, unknown> = { type };
  switch (type) {
    case "ActivityScheduled":
      Object.assign(p, { seq: x.seq, name: x.activity_name, input: jsonText(x.input) });
      break;
    case "TimerStarted":
      Object.assign(p, { seq: x.seq, duration: x.timer_duration });
      break;
    case "ChildWorkflowScheduled":
      Object.assign(p, { seq: x.seq, workflow_type: x.workflow_type, id: x.child_workflow_id, input: jsonText(x.input) });
      break;
    case "MarkerRecorded":
      Object.assign(p, { name: x.marker_name, input: jsonText(x.input) });
      break;
    case "WorkflowCompleted":
      p.result = jsonText(x.result);
      break;
    case "WorkflowFailed":
      p.failure = { type: x.failure?.type ?? "", message: x.failure?.message ?? "" };
      break;
    case "WorkflowContinuedAsNew":
      p.input = jsonText(x.input);
      break;
  }
  return p;
}

for (const origin of ["go", "ts"]) {
  const file = new URL(`./fixtures/${origin}.json`, import.meta.url);
  test(`fixtures from the ${origin} worker replay under the TypeScript SDK`, async (t) => {
    assert.ok(existsSync(file), `missing ${file.pathname}; record it with test/conformance/record.ts`);
    const fixtures = JSON.parse(readFileSync(file, "utf8")) as Fixture[];
    assert.ok(fixtures.length > 0);
    let tasks = 0;
    for (const f of fixtures) {
      const fn = workflows[f.workflow_type];
      assert.ok(fn, `no TypeScript twin for ${f.workflow_type}`);
      const info = { workflowId: f.workflow_id, runId: f.run_id, workflowType: f.workflow_type, taskQueue: f.task_queue };
      const where = `${f.workflow_id} run ${f.run_id.slice(0, 8)} (${f.status})`;

      const whole = await replay(fn, info, f.events);
      assert.ok(whole.closed, `${where}: not closed`);

      for (let i = 0; i < f.events.length; i++) {
        const ev = f.events[i]!;
        if (ev.type !== "WorkflowTaskCompleted") continue;
        const recorded: Event[] = [];
        for (let j = i + 1; j < f.events.length && f.events[j]!.type !== "WorkflowTaskCompleted"; j++) {
          if (EVENT_COMMAND.has(f.events[j]!.type)) recorded.push(f.events[j]!);
        }
        tasks++;
        const res = await replay(fn, info, f.events.slice(0, ev.seen_event_id));
        assert.deepEqual(
          res.commands.map((c) => project(eventTypeFor(c.type), c)),
          recorded.map((e) => project(e.type, e)),
          `${where}: task ending at event ${ev.id}`,
        );
      }
    }
    t.diagnostic(`${origin}: ${fixtures.length} runs, ${tasks} recorded workflow tasks re-issued identically`);
  });
}

// Negative control: the check is not vacuous. A Greeting twin that passes a
// different input to its second step must be caught on every origin.
test("a changed workflow is caught by the conformance check", async () => {
  const changed: WorkflowFn<string, string> = async (ctx, name) => {
    const g = await ctx.executeActivity<string>("Greet", name);
    return ctx.executeActivity<string>("Shout", g + "?");
  };
  for (const origin of ["go", "ts"]) {
    const fixtures = JSON.parse(readFileSync(new URL(`./fixtures/${origin}.json`, import.meta.url), "utf8")) as Fixture[];
    const runs = fixtures.filter((f) => f.workflow_type === "Greeting");
    assert.ok(runs.length > 0);
    for (const f of runs) {
      const info = { workflowId: f.workflow_id, runId: f.run_id, workflowType: f.workflow_type, taskQueue: f.task_queue };
      await assert.rejects(replay(changed, info, f.events), /activity input differs/, `${origin} ${f.workflow_id}`);
    }
  }
});
