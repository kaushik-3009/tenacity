// Ports of the Go SDK's replay tests (sdk/workflow/*_test.go): the same
// histories must produce the same commands and the same divergences.

import assert from "node:assert/strict";
import { test } from "node:test";
import type { WorkflowContext, WorkflowFn } from "../src/workflow.ts";
import { CanceledError, ChildWorkflowError, DEFAULT_VERSION, PanicError, VersionError, versionOf } from "../src/workflow.ts";
import { MalformedHistoryError, NonDeterminismError, replay } from "../src/replay.ts";
import type { TaskTrace } from "../src/replay.ts";
import { HB, HOUR, SECOND, info, run } from "./hb.ts";

// seqWF: a := Greet(name); return Shout(a)
const seqWF: WorkflowFn<string, string> = async (ctx, name) => {
  const g = await ctx.executeActivity<string>("Greet", name);
  return ctx.executeActivity<string>("Shout", g);
};

async function nd(p: Promise<unknown>): Promise<NonDeterminismError> {
  try {
    await p;
  } catch (e) {
    assert.ok(e instanceof NonDeterminismError, `want NonDeterminismError, got ${e}`);
    return e;
  }
  assert.fail("expected non-determinism");
}

// ---- replay_test.go ----

test("fresh run schedules the first activity", async () => {
  const res = await run(seqWF, new HB().started("bob"));
  assert.equal(res.commands.length, 1);
  assert.deepEqual(res.commands[0], { type: "ScheduleActivity", seq: 1, activity_name: "Greet", input: "bob" });
  assert.equal(res.seenEventId, 1);
});

test("replay uses recorded results", async () => {
  const h = new HB().started("bob").wtc(1).sched(1, "Greet", "bob").done(1, "Hello bob");
  let res = await run(seqWF, h);
  assert.equal(res.commands.length, 1);
  assert.equal(res.commands[0]!.activity_name, "Shout");
  assert.equal(res.commands[0]!.input, "Hello bob");
  h.wtc(h.last()).sched(2, "Shout", "Hello bob").done(2, "HELLO BOB");
  res = await run(seqWF, h);
  assert.deepEqual(res.commands, [{ type: "CompleteWorkflow", result: "HELLO BOB" }]);
});

test("activity failure surfaces to the workflow", async () => {
  const res = await run(seqWF, new HB().started("bob").wtc(1).sched(1, "Greet", "bob").failed(1, "boom"));
  assert.equal(res.commands.length, 1);
  assert.equal(res.commands[0]!.type, "FailWorkflow");
  // No activity name in this history, so Go prints the same double space.
  assert.equal(res.commands[0]!.failure!.message, "activity  (seq 1) failed after 3 attempt(s): boom");
  assert.equal(res.commands[0]!.failure!.type, "ApplicationError");
});

test("closed history replays as closed; a changed result is detected", async () => {
  const h = new HB().started("bob").wtc(1).sched(1, "Greet", "bob").done(1, "a").wtc(4).sched(2, "Shout", "a").done(2, "A");
  h.wtc(h.last()).add({ type: "WorkflowCompleted", result: "A" });
  const res = await run(seqWF, h);
  assert.ok(res.closed);
  assert.equal(res.commands.length, 0);
  h.evs[h.evs.length - 1]!.result = "B";
  const e = await nd(run(seqWF, h));
  assert.equal(e.reason, "workflow result differs");
});

test("activity name diff is reported like Go", async () => {
  const e = await nd(run(seqWF, new HB().started("bob").wtc(1).sched(1, "Greet_v2", "bob")));
  for (const want of ["activity name differs", 'name="Greet_v2"', 'name="Greet"', "event 3", "seq=1"]) {
    assert.ok(e.message.includes(want), `diff missing ${want}:\n${e.message}`);
  }
  // Byte-for-byte what Go prints for this history (TestNonDeterminismActivityNameDiff -v).
  assert.equal(
    e.message,
    "non-determinism in run run at workflow task 1, seq=1: activity name differs\n" +
      '  history : ActivityScheduled seq=1 name="Greet_v2" input_sha=1b0ed536deb3  (event 3)\n' +
      '  replayed: ActivityScheduled seq=1 name="Greet" input_sha=1b0ed536deb3',
  );
});

test("activity input diff", async () => {
  const e = await nd(run(seqWF, new HB().started("bob").wtc(1).sched(1, "Greet", "alice")));
  assert.equal(e.reason, "activity input differs");
});

test("missing and extra commands", async () => {
  let e = await nd(run(seqWF, new HB().started("bob").wtc(1).sched(1, "Greet", "bob").sched(2, "Other", 1)));
  assert.match(e.reason, /did not issue/);
  e = await nd(run(seqWF, new HB().started("bob").wtc(1)));
  assert.match(e.reason, /not in history/);
});

test("result for an unscheduled activity", async () => {
  const e = await nd(run(seqWF, new HB().started("bob").wtc(1).sched(1, "Greet", "bob").done(7, "x")));
  assert.equal(e.reason, "history has a result for a step the replayed code never started");
});

// raceWF starts A and B; whichever result the workflow sees first goes to C.
const raceWF: WorkflowFn = async (ctx) => {
  const winner = await Promise.race(["A", "B"].map(async (name) => {
    await ctx.executeActivity(name, name);
    return name;
  }));
  return ctx.executeActivity("C", winner);
};

test("replay respects workflow-task batches", async () => {
  // B completed first (event 5) and the second task saw only that (seen=5),
  // so it scheduled C("B"). A's result (event 8) arrived later.
  const h = new HB().started(null).wtc(1).sched(1, "A", "A").sched(2, "B", "B").done(2, "b").wtc(5).sched(3, "C", "B").done(1, "a");
  let res = await run(raceWF, h);
  assert.equal(res.commands.length, 0);
  h.done(3, "c");
  res = await run(raceWF, h);
  assert.deepEqual(res.commands, [{ type: "CompleteWorkflow", result: "c" }]);
});

test("a programming error fails the task, not the workflow", async () => {
  const fn: WorkflowFn = () => {
    (undefined as unknown as { x: () => void }).x();
  };
  await assert.rejects(run(fn, new HB().started(null)), (e: unknown) => e instanceof PanicError && /TypeError/.test(e.message));
});

test("malformed history is rejected", async () => {
  const h = new HB().started(null);
  h.evs[0]!.id = 2;
  await assert.rejects(run(seqWF, h), MalformedHistoryError);
  await assert.rejects(replay(seqWF, info, []), MalformedHistoryError);
  const bad = new HB().started(null).wtc(5);
  await assert.rejects(run(seqWF, bad), /invalid seen_event_id 5/);
});

const sleepWF: WorkflowFn = async (ctx) => {
  await ctx.sleep(5000);
  return ctx.executeActivity("After", "x");
};

test("timers", async () => {
  const h = new HB().started(null);
  let res = await run(sleepWF, h);
  assert.deepEqual(res.commands, [{ type: "StartTimer", seq: 1, timer_duration: 5 * SECOND }]);
  h.wtc(1).timerStarted(1, 5 * SECOND);
  res = await run(sleepWF, h);
  assert.equal(res.commands.length, 0, "workflow did not wait for the timer");
  h.timerFired(1);
  res = await run(sleepWF, h);
  assert.equal(res.commands[0]!.activity_name, "After");
  assert.equal(res.commands[0]!.seq, 2);
  const e = await nd(run(sleepWF, new HB().started(null).wtc(1).timerStarted(1, 7 * SECOND)));
  assert.equal(e.reason, "timer duration differs");
  assert.match(e.message, /history : TimerStarted seq=1 duration=7s/);
  assert.match(e.message, /replayed: TimerStarted seq=1 duration=5s/);
});

test("zero timer is immediate and unrecorded", async () => {
  const fn: WorkflowFn = async (ctx) => {
    await ctx.sleep(0);
    return "ok";
  };
  const res = await run(fn, new HB().started(null));
  assert.deepEqual(res.commands, [{ type: "CompleteWorkflow", result: "ok" }]);
});

// approvalWF waits up to 1h for an "approve" signal.
const approvalWF: WorkflowFn = async (ctx) => {
  const ch = ctx.signal<string>("approve");
  const ok = await ctx.condition(() => ch.length > 0, 3600_000);
  if (!ok) return "timed out";
  return "approved by " + (await ch.receive());
};

test("approval: signal path", async () => {
  const h = new HB().started(null);
  let res = await run(approvalWF, h);
  assert.deepEqual(res.commands, [{ type: "StartTimer", seq: 1, timer_duration: HOUR }]);
  h.wtc(1).timerStarted(1, HOUR).signal("approve", "ada");
  res = await run(approvalWF, h);
  assert.deepEqual(res.commands, [{ type: "CompleteWorkflow", result: "approved by ada" }]);
});

test("approval: timeout path", async () => {
  const res = await run(approvalWF, new HB().started(null).wtc(1).timerStarted(1, HOUR).timerFired(1));
  assert.deepEqual(res.commands, [{ type: "CompleteWorkflow", result: "timed out" }]);
});

test("signals are buffered per name, in order", async () => {
  const fn: WorkflowFn = async (ctx) => {
    const ch = ctx.signal<number>("s");
    const a = await ch.receive();
    const b = await ch.receive();
    if (ch.tryReceive().ok) throw new Error("extra signal");
    return a * 10 + b;
  };
  const res = await run(fn, new HB().started(null).signal("s", 1).signal("other", 9).signal("s", 2));
  assert.deepEqual(res.commands, [{ type: "CompleteWorkflow", result: 12 }]);
});

test("two receivers on one channel each get their own signal", async () => {
  const fn: WorkflowFn = async (ctx) => {
    const ch = ctx.signal<number>("s");
    return Promise.all([ch.receive(), ch.receive()]);
  };
  const h = new HB().started(null);
  assert.equal((await run(fn, h)).commands.length, 0);
  h.signal("s", 1).signal("s", 2);
  assert.deepEqual((await run(fn, h)).commands, [{ type: "CompleteWorkflow", result: [1, 2] }]);
});

test("onTask reports each task, logs and divergence", async () => {
  const wf: WorkflowFn = async (ctx) => {
    ctx.log("start", { n: 1 });
    const g = await ctx.executeActivity<string>("Greet", "bob");
    ctx.log("greeted", { g });
    await ctx.executeActivity("Shout", g);
    return null;
  };
  const h = new HB().started(null).wtc(1).sched(1, "Greet", "bob").done(1, "Hello bob");
  const traces: TaskTrace[] = [];
  await replay(wf, info, h.evs, { onTask: (t) => traces.push(t) });
  assert.equal(traces.length, 2);
  const [t1, t2] = traces as [TaskTrace, TaskTrace];
  assert.ok(t1.task === 1 && !t1.isNew && t1.recorded!.length === 1 && t1.issued.length === 1 && t1.logs.length === 1 && t1.logs[0]!.replaying);
  assert.ok(t2.task === 2 && t2.isNew && t2.delivered.length === 1 && t2.delivered[0]!.type === "ActivityCompleted");
  assert.ok(t2.issued.length === 1 && t2.issued[0]!.activity_name === "Shout" && t2.logs.length === 1 && !t2.logs[0]!.replaying);

  const changed: WorkflowFn = (ctx) => ctx.executeActivity("Wave", "bob");
  const traces2: TaskTrace[] = [];
  await assert.rejects(replay(changed, info, h.evs, { onTask: (t) => traces2.push(t) }), NonDeterminismError);
  assert.equal(traces2.length, 1);
  assert.ok(traces2[0]!.err instanceof NonDeterminismError);
});

// ---- cancel_test.go ----

// cleanupWF runs Work; if canceled, it runs Release on a context that
// ignores the cancel, then stops with the cancel.
const cleanupWF: WorkflowFn = async (ctx) => {
  try {
    return await ctx.executeActivity<string>("Work", null);
  } catch (err) {
    if (!(err instanceof CanceledError)) throw err;
    const clean = ctx.withoutCancel();
    await clean.executeActivity("Release", ctx.cancelReason);
    throw new Error("stopped: " + err.message, { cause: err });
  }
};

test("cancel wakes a blocked await and clean-up runs", async () => {
  const h = new HB().started(null).wtc(1).sched(1, "Work", null).cancelRequested("user hit stop");
  let res = await run(cleanupWF, h);
  assert.deepEqual(res.commands, [{ type: "ScheduleActivity", seq: 2, activity_name: "Release", input: "user hit stop" }]);
  h.wtc(h.last()).sched(2, "Release", "user hit stop").done(2, null);
  res = await run(cleanupWF, h);
  assert.deepEqual(res.commands, [{ type: "FailWorkflow", failure: { type: "Canceled", message: "stopped: workflow canceled" } }]);
});

test("a result in the same batch as the cancel request wins", async () => {
  const res = await run(cleanupWF, new HB().started(null).wtc(1).sched(1, "Work", null).done(1, "ok").cancelRequested(""));
  assert.deepEqual(res.commands, [{ type: "CompleteWorkflow", result: "ok" }]);
});

test("blocking calls after cancel", async () => {
  const got: string[] = [];
  const outcome = async (p: Promise<unknown>) => {
    try {
      return String(await p);
    } catch (e) {
      return (e as Error).message;
    }
  };
  const wf: WorkflowFn = async (ctx: WorkflowContext) => {
    got.push("await:" + (await outcome(ctx.condition(() => false, 3600_000))));
    got.push("receive:" + (await outcome(ctx.signal("go").receive())));
    got.push("sleep:" + (await outcome(ctx.sleep(60_000))));
    got.push("activity:" + (await outcome(ctx.executeActivity("Late", null))));
    got.push(`canceled:${ctx.isCanceled} ${ctx.cancelReason}`);
    got.push("await2:" + (await outcome(ctx.condition(() => false))));
    throw new CanceledError();
  };
  const res = await run(wf, new HB().started(null).wtc(1).timerStarted(1, HOUR).cancelRequested("why"));
  assert.deepEqual(got, [
    "await:workflow canceled",
    "receive:workflow canceled",
    "sleep:workflow canceled",
    "activity:workflow canceled",
    "canceled:true why",
    "await2:workflow canceled",
  ]);
  assert.equal(res.commands.length, 1, "nothing but the close should be issued");
  assert.equal(res.commands[0]!.failure!.type, "Canceled");
});

test("steps after cancel are not scheduled", async () => {
  const res = await run(seqWF, new HB().started("bob").wtc(1).sched(1, "Greet", "bob").done(1, "Hello bob").cancelRequested(""));
  assert.equal(res.commands.length, 1);
  assert.equal(res.commands[0]!.type, "FailWorkflow");
  assert.equal(res.commands[0]!.failure!.type, "Canceled");
});

test("terminated history is closed", async () => {
  const h = new HB().started(null).wtc(1).sched(1, "Work", null).add({ type: "WorkflowTerminated", failure: { type: "Terminated", message: "ops" } });
  const res = await run(cleanupWF, h);
  assert.ok(res.closed);
  assert.equal(res.commands.length, 0);
});

// ---- child_test.go ----

const parentWF: WorkflowFn = async (ctx) => {
  let out: string;
  try {
    out = await ctx.executeChild<string>("Child", "in");
  } catch (err) {
    if (err instanceof ChildWorkflowError) throw new Error(`child ${err.workflowId} ${err.status}: ${err.failure.message}`);
    throw err;
  }
  await ctx.executeActivity("Use", out);
  return out + "!";
};

test("child workflow command and result", async () => {
  const h = new HB().started(null);
  let res = await run(parentWF, h);
  assert.deepEqual(res.commands, [{ type: "StartChildWorkflow", seq: 1, child_workflow_id: "wf-child1-run", workflow_type: "Child", input: "in" }]);
  h.wtc(1).childSched(1, "Child", "wf-child1-run", "in").childStarted(1, "wf-child1-run");
  res = await run(parentWF, h);
  assert.equal(res.commands.length, 0, "woken by ChildWorkflowStarted");
  h.childDone(1, "wf-child1-run", "out");
  res = await run(parentWF, h);
  assert.equal(res.commands[0]!.activity_name, "Use");
  assert.equal(res.commands[0]!.input, "out");
});

test("child workflow failure", async () => {
  const h = new HB().started(null).wtc(1).childSched(1, "Child", "wf-child1-run", "in").add({
    type: "ChildWorkflowFailed", seq: 1, child_workflow_id: "wf-child1-run", child_status: "TERMINATED",
    failure: { type: "Terminated", message: "ops" },
  });
  const res = await run(parentWF, h);
  assert.equal(res.commands[0]!.type, "FailWorkflow");
  assert.equal(res.commands[0]!.failure!.message, "child wf-child1-run TERMINATED: ops");
});

test("child workflow non-determinism", async () => {
  let e = await nd(run(parentWF, new HB().started(null).wtc(1).childSched(1, "OtherChild", "wf-child1-run", "in")));
  assert.equal(e.reason, "child workflow type differs");
  e = await nd(run(parentWF, new HB().started(null).wtc(1).childSched(1, "Child", "other-id", "in")));
  assert.equal(e.reason, "child workflow ID differs");
});

// counterWF counts to 10, continuing as new every 3 steps.
const counterWF: WorkflowFn<number> = async (ctx, n) => {
  for (let i = 0; i < 3; i++) {
    if (n >= 10) return n;
    await ctx.executeActivity("Tick", n);
    n++;
  }
  return ctx.continueAsNew(n);
};

test("continue as new", async () => {
  const h = new HB().started(7).wtc(1).sched(1, "Tick", 7).done(1, null);
  h.wtc(h.last()).sched(2, "Tick", 8).done(2, null);
  h.wtc(h.last()).sched(3, "Tick", 9).done(3, null);
  let res = await run(counterWF, h);
  assert.deepEqual(res.commands, [{ type: "ContinueAsNew", input: 10 }]);
  h.wtc(h.last()).add({ type: "WorkflowContinuedAsNew", input: 10, new_run_id: "next" });
  assert.ok((await run(counterWF, h)).closed);
  h.evs[h.evs.length - 1]!.input = 11;
  const e = await nd(run(counterWF, h));
  assert.equal(e.reason, "continue-as-new input differs");
  const h2 = new HB().started(10, { continued_from_run_id: "run" });
  res = await run(counterWF, h2);
  assert.deepEqual(res.commands, [{ type: "CompleteWorkflow", result: 10 }]);
});

test("history length and info", async () => {
  const lens: number[] = [];
  let got: WorkflowContext["info"] | undefined;
  const wf: WorkflowFn = async (ctx) => {
    got = ctx.info;
    lens.push(ctx.historyLength);
    await ctx.sleep(1e-6); // 1ns, as in the Go test
    lens.push(ctx.historyLength);
    await ctx.sleep(1e-6);
    return null;
  };
  const h = new HB().started(null, { parent: { workflow_id: "p", run_id: "pr", seq: 4 }, continued_from_run_id: "prev", schedule_id: "nightly" });
  h.wtc(1).timerStarted(1, 1).timerFired(1).wtc(4).timerStarted(2, 1);
  await run(wf, h);
  assert.deepEqual(lens, [1, 4]);
  assert.equal(got!.parent!.seq, 4);
  assert.equal(got!.continuedFromRunId, "prev");
  assert.equal(got!.scheduleId, "nightly");
});

test("child after cancel is not started", async () => {
  const res = await run(parentWF, new HB().started(null).cancelRequested(""));
  assert.equal(res.commands.length, 1);
  assert.equal(res.commands[0]!.type, "FailWorkflow");
  assert.equal(res.commands[0]!.failure!.type, "Canceled");
});

// ---- version_test.go ----

function reviewWF(min: number, max: number, got?: number[]): WorkflowFn<string> {
  return async (ctx, name) => {
    let g = await ctx.executeActivity<string>("Greet", name);
    const v = ctx.getVersion("review", min, max);
    got?.push(v);
    if (v >= 1) g = await ctx.executeActivity<string>("Review", g);
    return ctx.executeActivity<string>("Shout", g);
  };
}

const oldHistory = () => new HB().started("bob").wtc(1).sched(1, "Greet", "bob").done(1, "Hello bob").wtc(4).sched(2, "Shout", "Hello bob");

function newHistory(v: number): HB {
  const h = new HB().started("bob").wtc(1).sched(1, "Greet", "bob").done(1, "Hello bob").wtc(4).marker("review", v);
  return v >= 1 ? h.sched(2, "Review", "Hello bob") : h.sched(2, "Shout", "Hello bob");
}

test("getVersion: an old run keeps the old branch", async () => {
  const got: number[] = [];
  let res = await run(reviewWF(DEFAULT_VERSION, 1, got), oldHistory());
  assert.equal(res.commands.length, 0);
  assert.deepEqual(got, [DEFAULT_VERSION]);
  res = await run(reviewWF(DEFAULT_VERSION, 1), oldHistory().done(2, "HELLO BOB!"));
  assert.equal(res.commands[0]!.type, "CompleteWorkflow");
});

test("getVersion: a new run records max", async () => {
  const got: number[] = [];
  const res = await run(reviewWF(DEFAULT_VERSION, 1, got), new HB().started("bob").wtc(1).sched(1, "Greet", "bob").done(1, "Hello bob"));
  assert.deepEqual(res.commands[0], { type: "RecordMarker", marker_name: "version/review", input: { version: 1 } });
  assert.equal(res.commands[1]!.activity_name, "Review");
  assert.deepEqual(got, [1]);
  assert.deepEqual(res.versions, { review: 1 });
});

test("getVersion: replays the recorded version", async () => {
  let got: number[] = [];
  let res = await run(reviewWF(DEFAULT_VERSION, 1, got), newHistory(1));
  assert.equal(res.commands.length, 0);
  assert.deepEqual(got, [1]);
  got = [];
  res = await run(reviewWF(DEFAULT_VERSION, 2, got), newHistory(1));
  assert.equal(res.commands.length, 0);
  assert.deepEqual(got, [1]);
});

test("getVersion: an unsupported version fails the task", async () => {
  for (const [h, min, max, want] of [
    [oldHistory(), 1, 1, DEFAULT_VERSION],
    [newHistory(2), DEFAULT_VERSION, 1, 2],
  ] as const) {
    await assert.rejects(run(reviewWF(min, max), h), (e: unknown) => {
      assert.ok(e instanceof VersionError);
      assert.equal(e.changeId, "review");
      assert.equal(e.version, want);
      assert.equal(e.min, min);
      assert.equal(e.max, max);
      return true;
    });
  }
});

test("getVersion: a version error fails the task even if the code catches it", async () => {
  const fn: WorkflowFn = async (ctx) => {
    try {
      ctx.getVersion("x", 2, 3);
    } catch {
      // swallowed
    }
    return "done";
  };
  const h = new HB().started(null).wtc(1).marker("x", 1);
  await assert.rejects(run(fn, h), VersionError);
});

test("getVersion: removed call is non-determinism", async () => {
  const e = await nd(run(seqWF, newHistory(DEFAULT_VERSION)));
  assert.ok(e.reason === "command type differs" || e.reason === "history has a command the replayed code did not issue", e.reason);
});

test("getVersion: moved call is non-determinism", async () => {
  const moved: WorkflowFn<string> = async (ctx, name) => {
    ctx.getVersion("review", DEFAULT_VERSION, 1);
    return seqWF(ctx, name);
  };
  await nd(run(moved, newHistory(1)));
});

test("getVersion: the same change twice records once", async () => {
  const twice: WorkflowFn = (ctx) => [ctx.getVersion("x", DEFAULT_VERSION, 3), ctx.getVersion("x", DEFAULT_VERSION, 3)];
  const res = await run(twice, new HB().started(null));
  assert.equal(res.commands.length, 2);
  assert.equal(res.commands[0]!.type, "RecordMarker");
  assert.deepEqual(res.commands[1], { type: "CompleteWorkflow", result: [3, 3] });
});

test("versionOf", () => {
  const ev = new HB().marker("a/b", 4).evs[0]!;
  assert.deepEqual(versionOf(ev), { changeId: "a/b", version: 4 });
  assert.equal(versionOf({ id: 1, time: "", type: "MarkerRecorded", marker_name: "side-effect/1", input: 1 }), undefined);
});
