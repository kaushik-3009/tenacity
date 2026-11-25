// Replay: re-executes workflow code against history and returns the commands
// it issues after the end of history. A port of sdk/workflow/execution.go and
// replay.go; the batching, matching rules and divergence messages are the
// same, so both SDKs judge a history the same way (ADR-0031).

import { createHash } from "node:crypto";
import type { Command, Event } from "./api.ts";
import { EVENT_COMMAND, EVENT_RESULT, eventTypeFor, isTerminalEvent } from "./api.ts";
import type { LogLine, WorkflowFn, WorkflowInfo } from "./workflow.ts";
import { ActivityError, ChildWorkflowError, Env, versionMarker, versionOf } from "./workflow.ts";

export interface ReplayResult {
  /** New commands produced after the end of history. */
  commands: Command[];
  /** The last history event the replay consumed. */
  seenEventId: number;
  /** History already contains a terminal event. */
  closed: boolean;
  /** Versions getVersion returned, by change ID (ADR-0027). */
  versions: Record<string, number>;
}

/** What one workflow task did during a replay (used by debuggers and the worker). */
export interface TaskTrace {
  task: number;
  now: Date;
  delivered: Event[];
  logs: LogLine[];
  issued: Command[];
  /** Command events history recorded for this task; undefined for the new task. */
  recorded: Event[] | undefined;
  isNew: boolean;
  err: Error | undefined;
}

export interface ReplayOptions {
  onTask?: (t: TaskTrace) => void;
}

/** Replayed code diverged from recorded history (ADR-0004). */
export class NonDeterminismError extends Error {
  readonly runId: string;
  readonly workflowTask: number;
  readonly eventId: number;
  readonly seq: number;
  readonly historyDesc: string;
  readonly replayedDesc: string;
  readonly reason: string;
  constructor(f: { runId: string; workflowTask: number; eventId?: number; seq?: number; historyDesc: string; replayedDesc: string; reason: string }) {
    const eventId = f.eventId ?? 0;
    const seq = f.seq ?? 0;
    let msg = `non-determinism in run ${f.runId} at workflow task ${f.workflowTask}`;
    if (seq > 0) msg += `, seq=${seq}`;
    msg += `: ${f.reason}\n`;
    msg += eventId > 0 ? `  history : ${f.historyDesc}  (event ${eventId})\n` : `  history : ${f.historyDesc}\n`;
    msg += `  replayed: ${f.replayedDesc}`;
    super(msg);
    this.name = "NonDeterminismError";
    this.runId = f.runId;
    this.workflowTask = f.workflowTask;
    this.eventId = eventId;
    this.seq = seq;
    this.historyDesc = f.historyDesc;
    this.replayedDesc = f.replayedDesc;
    this.reason = f.reason;
  }
}

/** History that cannot be replayed at all (not contiguous, bad seen IDs, ...). */
export class MalformedHistoryError extends Error {
  constructor(msg: string) {
    super(msg);
    this.name = "MalformedHistoryError";
  }
}

interface Batch {
  wtc: Event;
  cmds: Event[];
}

/** Replays history and returns the new commands, or throws the divergence. */
export async function replay(fn: WorkflowFn, info: WorkflowInfo, history: Event[], opts: ReplayOptions = {}): Promise<ReplayResult> {
  if (history.length === 0 || history[0]!.type !== "WorkflowStarted") {
    throw new MalformedHistoryError("history must start with WorkflowStarted");
  }
  contiguous(history, 1);
  const { batches, results, closed } = split(history);
  const first = history[0]!;

  const env = new Env(
    {
      ...info,
      ...(first.parent ? { parent: first.parent } : {}),
      ...(first.continued_from_run_id ? { continuedFromRunId: first.continued_from_run_id } : {}),
      ...(first.schedule_id ? { scheduleId: first.schedule_id } : {}),
    },
    eventTime(first),
  );
  for (const ev of history) {
    const v = versionOf(ev);
    if (v) env.markers.set(versionMarker(v.changeId), v.version);
  }

  let tasks = 0;
  let delivered: Event[] = [];
  let ri = 0;
  const observe = (recorded: Event[] | undefined, isNew: boolean, err: Error | undefined) => {
    opts.onTask?.({ task: tasks, now: env.now, delivered, logs: env.logs, issued: [...env.issued], recorded, isNew, err });
    delivered = [];
    env.logs = [];
  };
  const deliverUpTo = (id: number) => {
    while (ri < results.length && results[ri]!.id <= id) {
      const ev = results[ri]!;
      delivered.push(ev);
      deliver(env, ev, tasks);
      ri++;
    }
    env.applyCancel();
  };
  const step = async () => {
    if (!env.started) env.start(fn, first.input);
    await env.runUntilBlocked();
    if (env.fatal) throw env.fatal;
    if (env.done && !env.terminal) {
      env.terminal = true;
      const can = env.continueAs;
      if (can) {
        const c: Command = { type: "ContinueAsNew", input: can.input };
        if (can.workflowType) c.workflow_type = can.workflowType;
        if (can.taskQueue) c.task_queue = can.taskQueue;
        env.issue(c);
      } else if (env.failure) {
        env.issue({ type: "FailWorkflow", failure: env.failure });
      } else {
        env.issue({ type: "CompleteWorkflow", result: env.result });
      }
    }
  };
  const run = async (recorded: Event[] | undefined, isNew: boolean, body: () => Promise<void>) => {
    try {
      await body();
    } catch (err) {
      const e = err instanceof Error ? err : new Error(String(err));
      observe(recorded, isNew, e);
      throw e;
    }
    observe(recorded, isNew, undefined);
  };

  env.replaying = true;
  for (const b of batches) {
    const seen = b.wtc.seen_event_id ?? 0;
    if (seen < 1 || seen >= b.wtc.id) {
      throw new MalformedHistoryError(`event ${b.wtc.id}: invalid seen_event_id ${seen}`);
    }
    tasks++;
    env.now = eventTime(history[seen - 1]!);
    env.historyLen = seen;
    await run(b.cmds, false, async () => {
      deliverUpTo(seen);
      await step();
      match(env, tasks, b.cmds);
    });
    env.issued = [];
  }
  env.replaying = false;

  const last = history[history.length - 1]!;
  if (closed) {
    return { commands: [], seenEventId: last.id, closed: true, versions: Object.fromEntries(env.versions) };
  }
  tasks++;
  env.now = eventTime(last);
  env.historyLen = last.id;
  await run(undefined, true, async () => {
    deliverUpTo(last.id);
    await step();
  });
  return { commands: env.issued, seenEventId: last.id, closed: false, versions: Object.fromEntries(env.versions) };
}

function eventTime(ev: Event): Date {
  const d = new Date(ev.time);
  return Number.isNaN(d.getTime()) ? new Date(0) : d;
}

function deliver(env: Env, ev: Event, task: number): void {
  if (ev.type === "WorkflowCancelRequested") {
    env.canceled = true;
    if (ev.failure) env.cancelReason = ev.failure.message;
    return;
  }
  if (ev.type === "SignalReceived") {
    const name = ev.signal_name ?? "";
    let q = env.signals.get(name);
    if (!q) {
      q = [];
      env.signals.set(name, q);
    }
    q.push(ev.input);
    return;
  }
  const seq = ev.seq ?? 0;
  let value: unknown;
  let err: unknown;
  switch (ev.type) {
    case "ActivityCompleted":
    case "ChildWorkflowCompleted":
      value = ev.result;
      break;
    case "ChildWorkflowFailed":
      err = new ChildWorkflowError(ev.child_workflow_id ?? "", ev.child_run_id ?? "", ev.workflow_type ?? "", ev.child_status ?? "", ev.failure ?? { message: "" });
      break;
    case "ActivityFailed":
      err = new ActivityError(ev.activity_name ?? "", seq, ev.attempt ?? 0, ev.failure ?? { message: "" });
      break;
    case "TimerFired":
      break;
  }
  if (!env.settle(seq, value, err)) {
    throw new NonDeterminismError({
      runId: env.info.runId,
      workflowTask: task,
      eventId: ev.id,
      seq,
      historyDesc: describeEvent(ev),
      replayedDesc: "<no matching command>",
      reason: "history has a result for a step the replayed code never started",
    });
  }
}

/** Compares the commands issued while replaying one recorded task with what it recorded. */
function match(env: Env, wt: number, recorded: Event[]): void {
  const issued = env.issued;
  const n = Math.max(recorded.length, issued.length);
  for (let k = 0; k < n; k++) {
    if (k >= recorded.length) {
      const c = issued[k]!;
      throw new NonDeterminismError({
        runId: env.info.runId, workflowTask: wt, seq: c.seq ?? 0,
        historyDesc: "<nothing>", replayedDesc: describeCommand(c),
        reason: "replayed code issued a command that is not in history",
      });
    }
    if (k >= issued.length) {
      const ev = recorded[k]!;
      throw new NonDeterminismError({
        runId: env.info.runId, workflowTask: wt, eventId: ev.id, seq: ev.seq ?? 0,
        historyDesc: describeEvent(ev), replayedDesc: "<nothing>",
        reason: "history has a command the replayed code did not issue",
      });
    }
    const ev = recorded[k]!;
    const c = issued[k]!;
    const reason = diff(ev, c);
    if (reason) {
      throw new NonDeterminismError({
        runId: env.info.runId, workflowTask: wt, eventId: ev.id, seq: ev.seq ?? 0,
        historyDesc: describeEvent(ev), replayedDesc: describeCommand(c), reason,
      });
    }
  }
}

function diff(ev: Event, c: Command): string {
  if (eventTypeFor(c.type) !== ev.type) return "command type differs";
  switch (ev.type) {
    case "ActivityScheduled":
      if ((ev.seq ?? 0) !== (c.seq ?? 0)) return "sequence number differs";
      if ((ev.activity_name ?? "") !== (c.activity_name ?? "")) return "activity name differs";
      if (hashJSON(ev.input) !== hashJSON(c.input)) return "activity input differs";
      break;
    case "TimerStarted":
      if ((ev.seq ?? 0) !== (c.seq ?? 0)) return "sequence number differs";
      if ((ev.timer_duration ?? 0) !== (c.timer_duration ?? 0)) return "timer duration differs";
      break;
    case "ChildWorkflowScheduled":
      if ((ev.seq ?? 0) !== (c.seq ?? 0)) return "sequence number differs";
      if ((ev.workflow_type ?? "") !== (c.workflow_type ?? "")) return "child workflow type differs";
      if ((ev.child_workflow_id ?? "") !== (c.child_workflow_id ?? "")) return "child workflow ID differs";
      if (hashJSON(ev.input) !== hashJSON(c.input)) return "child workflow input differs";
      break;
    case "WorkflowContinuedAsNew":
      if (c.workflow_type && ev.workflow_type !== c.workflow_type) return "continue-as-new workflow type differs";
      if (hashJSON(ev.input) !== hashJSON(c.input)) return "continue-as-new input differs";
      break;
    case "MarkerRecorded":
      if ((ev.marker_name ?? "") !== (c.marker_name ?? "")) return "marker name differs";
      if (hashJSON(ev.input) !== hashJSON(c.input)) return "marker value differs";
      break;
    case "WorkflowCompleted":
      if (hashJSON(ev.result) !== hashJSON(c.result)) return "workflow result differs";
      break;
  }
  return "";
}

/** Compact JSON text of a value; "" for a missing one (Go's empty RawMessage). */
export function jsonText(v: unknown): string {
  return v === undefined ? "" : (JSON.stringify(v) ?? "");
}

/** The first 12 hex digits of the SHA-256 of the compact JSON, as in Go. */
export function hashJSON(v: unknown): string {
  return createHash("sha256").update(jsonText(v)).digest("hex").slice(0, 12);
}

/** Formats nanoseconds like Go's time.Duration.String. */
export function formatDuration(ns: number): string {
  if (ns === 0) return "0s";
  const neg = ns < 0;
  let n = Math.abs(ns);
  let out: string;
  const num = (x: number) => String(Number(x.toFixed(9)));
  if (n < 1e3) out = `${n}ns`;
  else if (n < 1e6) out = `${num(n / 1e3)}µs`;
  else if (n < 1e9) out = `${num(n / 1e6)}ms`;
  else {
    const h = Math.floor(n / 3.6e12);
    n -= h * 3.6e12;
    const m = Math.floor(n / 6e10);
    n -= m * 6e10;
    const s = `${num(n / 1e9)}s`;
    out = h > 0 ? `${h}h${m}m${s}` : m > 0 ? `${m}m${s}` : s;
  }
  return neg ? "-" + out : out;
}

const q = (s: string | undefined) => JSON.stringify(s ?? "");

export function describeEvent(ev: Event): string {
  switch (ev.type) {
    case "MarkerRecorded":
      return `${ev.type} ${ev.marker_name ?? ""}=${jsonText(ev.input)}`;
    case "TimerStarted":
    case "TimerFired":
      return `${ev.type} seq=${ev.seq ?? 0} duration=${formatDuration(ev.timer_duration ?? 0)}`;
    case "ActivityScheduled":
    case "ActivityCompleted":
    case "ActivityFailed":
      return `${ev.type} seq=${ev.seq ?? 0} name=${q(ev.activity_name)} input_sha=${hashJSON(ev.input)}`;
    case "WorkflowCompleted":
      return `${ev.type} result_sha=${hashJSON(ev.result)}`;
    case "ChildWorkflowScheduled":
      return `${ev.type} seq=${ev.seq ?? 0} type=${q(ev.workflow_type)} id=${q(ev.child_workflow_id)} input_sha=${hashJSON(ev.input)}`;
    case "ChildWorkflowCompleted":
    case "ChildWorkflowFailed":
      return `${ev.type} seq=${ev.seq ?? 0} id=${q(ev.child_workflow_id)}`;
    case "WorkflowContinuedAsNew":
      return `${ev.type} input_sha=${hashJSON(ev.input)}`;
  }
  return ev.type;
}

export function describeCommand(c: Command): string {
  const t = eventTypeFor(c.type);
  switch (c.type) {
    case "RecordMarker":
      return `${t} ${c.marker_name ?? ""}=${jsonText(c.input)}`;
    case "StartTimer":
      return `${t} seq=${c.seq ?? 0} duration=${formatDuration(c.timer_duration ?? 0)}`;
    case "ScheduleActivity":
      return `${t} seq=${c.seq ?? 0} name=${q(c.activity_name)} input_sha=${hashJSON(c.input)}`;
    case "CompleteWorkflow":
      return `${t} result_sha=${hashJSON(c.result)}`;
    case "StartChildWorkflow":
      return `${t} seq=${c.seq ?? 0} type=${q(c.workflow_type)} id=${q(c.child_workflow_id)} input_sha=${hashJSON(c.input)}`;
    case "ContinueAsNew":
      return `${t} input_sha=${hashJSON(c.input)}`;
  }
  return t;
}

function split(history: Event[]): { batches: Batch[]; results: Event[]; closed: boolean } {
  const batches: Batch[] = [];
  const results: Event[] = [];
  let closed = false;
  for (const ev of history) {
    if (ev.type === "WorkflowTaskCompleted") {
      batches.push({ wtc: ev, cmds: [] });
    } else if (EVENT_COMMAND.has(ev.type)) {
      const b = batches[batches.length - 1];
      if (!b) throw new MalformedHistoryError(`command event ${ev.id} before any workflow task`);
      b.cmds.push(ev);
      if (isTerminalEvent(ev.type)) closed = true;
    } else if (ev.type === "WorkflowTerminated") {
      closed = true;
    } else if (EVENT_RESULT.has(ev.type)) {
      results.push(ev);
    }
  }
  return { batches, results, closed };
}

function contiguous(events: Event[], first: number): void {
  events.forEach((ev, i) => {
    if (ev.id !== first + i) {
      throw new MalformedHistoryError(`history is not contiguous: position ${i} has event id ${ev.id}, want ${first + i}`);
    }
  });
}
