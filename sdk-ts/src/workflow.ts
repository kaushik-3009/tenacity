// The API available to workflow code, and the per-task environment behind it.
//
// Workflow code must be deterministic: given the same history it must issue
// the same commands in the same order. Use the WorkflowContext instead of
// timers (ctx.sleep), Date.now (ctx.now()), Math.random and direct I/O
// (activities). Only await promises the context returns (and combinations of
// them such as Promise.all): the runtime decides when each one resolves, in
// the order history records, and an await on anything else (a real timer, a
// fetch) breaks replay. Divergences that change commands are reported as
// NonDeterminismError (ADR-0004, ADR-0031).

import type { Command, Event, Failure, ParentRef, RetryPolicy, Status } from "./api.ts";
import { FailureType, msToNs } from "./api.ts";

/** A workflow implementation. */
export type WorkflowFn<In = any, Out = any> = (ctx: WorkflowContext, input: In) => Promise<Out> | Out;

/** Describes the running workflow. */
export interface WorkflowInfo {
  workflowId: string;
  runId: string;
  workflowType: string;
  taskQueue: string;
  /** Set when the run is (a continuation of) a child workflow. */
  parent?: ParentRef;
  /** The run this one continues (continue-as-new). */
  continuedFromRunId?: string;
  /** The schedule that started the run, if any. */
  scheduleId?: string;
}

/** Retry policy in milliseconds. Zero or missing fields take server defaults. */
export interface RetryOptions {
  initialIntervalMs?: number;
  backoffCoefficient?: number;
  maximumIntervalMs?: number;
  /** 0 = server default, negative = unlimited. */
  maximumAttempts?: number;
}

export interface ActivityOptions {
  startToCloseTimeoutMs?: number;
  /**
   * When > 0 the worker heartbeats automatically while the activity runs, so a
   * dead worker is detected within this time instead of after start-to-close.
   */
  heartbeatTimeoutMs?: number;
  retry?: RetryOptions;
}

export interface ChildWorkflowOptions {
  /**
   * The child's workflow ID. The default, "<parent ID>-child<seq>-<first 8
   * characters of the parent run ID>", is unique per call.
   */
  workflowId?: string;
  /** The child's task queue (default: the parent's). */
  taskQueue?: string;
}

export interface ContinueAsNewOptions {
  workflowType?: string;
  taskQueue?: string;
}

/** What GetVersion returns for a run that passed the change before it existed. */
export const DEFAULT_VERSION = -1;

const VERSION_MARKER_PREFIX = "version/";

/** The marker name getVersion records for changeId. */
export function versionMarker(changeId: string): string {
  return VERSION_MARKER_PREFIX + changeId;
}

/** The change ID and version a MarkerRecorded event holds, if it is a version marker. */
export function versionOf(ev: Event): { changeId: string; version: number } | undefined {
  if (ev.type !== "MarkerRecorded" || !ev.marker_name || ev.marker_name.length <= VERSION_MARKER_PREFIX.length) return undefined;
  if (!ev.marker_name.startsWith(VERSION_MARKER_PREFIX)) return undefined;
  const v = ev.input as { version?: unknown } | null | undefined;
  if (v === null || typeof v !== "object" || typeof v.version !== "number") return undefined;
  return { changeId: ev.marker_name.slice(VERSION_MARKER_PREFIX.length), version: v.version };
}

// ---- Errors ----

/**
 * Thrown by awaits on a cancelable context once the run has been asked to
 * stop, and by activities, timers and children started on one afterwards
 * (ADR-0029). A workflow that throws it closes as CANCELED. Use
 * ctx.withoutCancel() for clean-up steps that must still run.
 */
export class CanceledError extends Error {
  constructor() {
    super("workflow canceled");
    this.name = "CanceledError";
  }
}

/** An activity failed for good (retries exhausted or non-retryable). */
export class ActivityError extends Error {
  readonly activityName: string;
  readonly seq: number;
  readonly attempt: number;
  readonly failure: Failure;
  constructor(activityName: string, seq: number, attempt: number, failure: Failure) {
    super(`activity ${activityName} (seq ${seq}) failed after ${attempt} attempt(s): ${failureText(failure)}`);
    this.name = "ActivityError";
    this.activityName = activityName;
    this.seq = seq;
    this.attempt = attempt;
    this.failure = failure;
  }
}

/** A child workflow failed, was canceled or terminated, or could not start. */
export class ChildWorkflowError extends Error {
  readonly workflowId: string;
  readonly runId: string;
  readonly workflowType: string;
  /** How the child closed; "" if it never started. */
  readonly status: Status | "";
  readonly failure: Failure;
  constructor(workflowId: string, runId: string, workflowType: string, status: Status | "", failure: Failure) {
    super(
      status === ""
        ? `child workflow ${workflowId} (${workflowType}) did not start: ${failureText(failure)}`
        : `child workflow ${workflowId} (${workflowType}) ${status}: ${failureText(failure)}`,
    );
    this.name = "ChildWorkflowError";
    this.workflowId = workflowId;
    this.runId = runId;
    this.workflowType = workflowType;
    this.status = status;
    this.failure = failure;
  }
}

/**
 * A failure with an explicit type, thrown by workflow code to fail the run
 * with that type (and by activities, see activity.ts).
 */
export class ApplicationFailure extends Error {
  readonly type: string;
  readonly details: string;
  readonly nonRetryable: boolean;
  constructor(message: string, opts: { type?: string; details?: string; nonRetryable?: boolean; cause?: unknown } = {}) {
    super(message, opts.cause === undefined ? undefined : { cause: opts.cause });
    this.name = "ApplicationFailure";
    this.type = opts.type || FailureType.Application;
    this.details = opts.details ?? "";
    this.nonRetryable = opts.nonRetryable ?? false;
  }
}

/** Thrown by ctx.continueAsNew; the runtime turns it into a ContinueAsNew command. */
export class ContinueAsNew extends Error {
  readonly input: unknown;
  readonly workflowType: string;
  readonly taskQueue: string;
  constructor(input: unknown, opts: ContinueAsNewOptions = {}) {
    super("continue as new");
    this.name = "ContinueAsNew";
    this.input = input;
    this.workflowType = opts.workflowType ?? "";
    this.taskQueue = opts.taskQueue ?? "";
  }
}

/**
 * A run's recorded version for a change is outside what the code supports.
 * The workflow task fails and the run waits for code that supports it.
 */
export class VersionError extends Error {
  readonly changeId: string;
  readonly version: number;
  readonly min: number;
  readonly max: number;
  readonly runId: string;
  constructor(changeId: string, version: number, min: number, max: number, runId: string) {
    const v = version === DEFAULT_VERSION ? "DefaultVersion (the run started before the change)" : String(version);
    super(
      `run ${runId}: change "${changeId}" is at version ${v}, but this code supports ${min}..${max}; ` +
        "keep the old branch until no running run needs it (tenacity replay -check -status RUNNING)",
    );
    this.name = "VersionError";
    this.changeId = changeId;
    this.version = version;
    this.min = min;
    this.max = max;
    this.runId = runId;
  }
}

/**
 * Workflow code hit a programming error (TypeError, ReferenceError, ...) or
 * threw from inside a condition. The workflow task fails and is retried, so
 * fixed code can pick the run up; the run itself does not fail.
 */
export class PanicError extends Error {
  readonly value: unknown;
  readonly stack_: string;
  constructor(value: unknown) {
    const msg = value instanceof Error ? `${value.name}: ${value.message}` : String(value);
    super(`workflow code panicked: ${msg}`);
    this.name = "PanicError";
    this.value = value;
    this.stack_ = value instanceof Error ? (value.stack ?? "") : "";
  }
}

export function failureText(f: Failure): string {
  return f.type ? `${f.type}: ${f.message}` : f.message;
}

// ---- Environment ----

export interface LogLine {
  msg: string;
  attrs: Record<string, unknown>;
  /** Emitted while re-executing recorded history. */
  replaying: boolean;
}

interface Pending {
  resolve(v: unknown): void;
  reject(e: unknown): void;
  cancelable: boolean;
  settled: boolean;
}

interface Waiter {
  ready(): boolean;
  fire(): void;
  cancelable: boolean;
  reject(e: unknown): void;
  done: boolean;
}

/** Per-execution state. Internal: used by replay.ts. */
export class Env {
  info: WorkflowInfo;
  nextSeq = 1;
  pending = new Map<number, Pending>();
  signals = new Map<string, unknown[]>();
  waiters: Waiter[] = [];
  issued: Command[] = [];
  now: Date;
  replaying = false;
  markers = new Map<string, number>();
  versions = new Map<string, number>();
  logs: LogLine[] = [];
  canceled = false;
  cancelReason = "";
  historyLen = 1;

  started = false;
  done = false;
  result: unknown = undefined;
  failure: Failure | undefined;
  continueAs: ContinueAsNew | undefined;
  terminal = false;
  /** An error that fails the workflow task whatever the code does with it. */
  fatal: Error | undefined;

  constructor(info: WorkflowInfo, now: Date) {
    this.info = info;
    this.now = now;
  }

  issue(c: Command): void {
    this.issued.push(c);
  }

  /** Starts the workflow function; it runs until its first await. */
  start(fn: WorkflowFn, input: unknown): void {
    this.started = true;
    const ctx = new WorkflowContext(this, {}, false);
    let p: Promise<unknown>;
    try {
      p = Promise.resolve(fn(ctx, input));
    } catch (e) {
      p = Promise.reject(e);
    }
    p.then(
      (v) => {
        this.done = true;
        try {
          this.result = toJSON(v);
        } catch (e) {
          this.failure = { type: FailureType.Application, message: "encode workflow result: " + errMessage(e) };
        }
      },
      (e) => {
        this.done = true;
        this.classify(e);
      },
    );
  }

  private classify(e: unknown): void {
    if (e instanceof ContinueAsNew) {
      this.continueAs = e;
      return;
    }
    if (e instanceof VersionError || e instanceof PanicError) {
      this.fatal ??= e;
      return;
    }
    if (isProgrammingError(e)) {
      this.fatal ??= new PanicError(e);
      return;
    }
    this.failure = failureOf(e);
  }

  /** Settles the future waiting for a result event. */
  settle(seq: number, value: unknown, err?: unknown): boolean {
    const p = this.pending.get(seq);
    if (!p) return false;
    this.pending.delete(seq);
    if (!p.settled) {
      p.settled = true;
      if (err !== undefined) p.reject(err);
      else p.resolve(value);
    }
    return true;
  }

  /** After a cancel request: rejects every cancelable wait still open. */
  applyCancel(): void {
    if (!this.canceled) return;
    for (const p of this.pending.values()) {
      if (p.cancelable && !p.settled) {
        p.settled = true;
        p.reject(new CanceledError());
      }
    }
    for (const w of this.waiters) {
      if (w.cancelable && !w.done) {
        w.done = true;
        w.reject(new CanceledError());
      }
    }
    this.waiters = this.waiters.filter((w) => !w.done);
  }

  /**
   * Runs the code until nothing can make progress: drains the microtasks
   * the delivered results queued, then wakes waiters whose condition holds,
   * one at a time in the order they started waiting, draining after each.
   */
  async runUntilBlocked(): Promise<void> {
    await drain();
    for (;;) {
      let fired = false;
      for (let i = 0; i < this.waiters.length; i++) {
        const w = this.waiters[i]!;
        if (w.done) continue;
        let ok: boolean;
        try {
          ok = w.ready();
        } catch (e) {
          this.fatal ??= new PanicError(e);
          return;
        }
        if (!ok) continue;
        w.done = true;
        w.fire();
        fired = true;
        await drain();
        if (this.fatal) return;
      }
      this.waiters = this.waiters.filter((w) => !w.done);
      if (!fired) return;
    }
  }

  wait(ready: () => boolean, fire: () => void, cancelable: boolean, reject: (e: unknown) => void): void {
    this.waiters.push({ ready, fire, cancelable, reject, done: false });
  }
}

/** Lets every queued microtask run (workflow code only awaits our promises). */
function drain(): Promise<void> {
  return new Promise((r) => setImmediate(r));
}

function isProgrammingError(e: unknown): boolean {
  return (
    e instanceof TypeError || e instanceof ReferenceError || e instanceof SyntaxError || e instanceof RangeError || e instanceof EvalError
  );
}

export function errMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/** The failure a workflow's thrown value closes the run with. */
export function failureOf(e: unknown): Failure {
  // Like errors.Is(err, ErrCanceled) in Go: a CanceledError anywhere in the
  // cause chain closes the run as CANCELED, with the outer message.
  for (let c: unknown = e, depth = 0; c instanceof Error && depth < 32; c = c.cause, depth++) {
    if (c instanceof CanceledError) return { type: FailureType.Canceled, message: errMessage(e) };
  }
  if (e instanceof ApplicationFailure) {
    const f: Failure = { type: e.type, message: e.message };
    if (e.details) f.details = e.details;
    if (e.nonRetryable) f.non_retryable = true;
    return f;
  }
  return { type: FailureType.Application, message: errMessage(e) };
}

/** Converts a value to the plain JSON value the server will store. */
export function toJSON(v: unknown): unknown {
  const text = JSON.stringify(v === undefined ? null : v);
  if (text === undefined) throw new TypeError(`value of type ${typeof v} cannot be encoded as JSON`);
  return JSON.parse(text);
}

function retryPolicy(r: RetryOptions | undefined): RetryPolicy | undefined {
  if (!r) return undefined;
  const p: RetryPolicy = {};
  if (r.initialIntervalMs) p.initial_interval = msToNs(r.initialIntervalMs);
  if (r.backoffCoefficient) p.backoff_coefficient = r.backoffCoefficient;
  if (r.maximumIntervalMs) p.maximum_interval = msToNs(r.maximumIntervalMs);
  if (r.maximumAttempts) p.maximum_attempts = r.maximumAttempts;
  return p;
}

// ---- Context ----

/** Delivers signals of one name in the order they arrived. */
export interface SignalChannel<T = unknown> {
  /** Waits for the next signal (rejects with CanceledError after a cancel request). */
  receive(): Promise<T>;
  /** Takes a buffered signal if there is one; never waits. */
  tryReceive(): { ok: true; value: T } | { ok: false };
  /** Number of buffered signals. */
  readonly length: number;
}

/** The handle workflow code uses for everything that must be durable. */
export class WorkflowContext {
  readonly #env: Env;
  readonly #opts: ActivityOptions;
  readonly #noCancel: boolean;

  constructor(env: Env, opts: ActivityOptions, noCancel: boolean) {
    this.#env = env;
    this.#opts = opts;
    this.#noCancel = noCancel;
  }

  get info(): WorkflowInfo {
    return this.#env.info;
  }

  /** Deterministic workflow time: the time of the latest event this task can see. */
  now(): Date {
    return new Date(this.#env.now.getTime());
  }

  /** True while re-executing recorded history; use it only to skip duplicate logging. */
  get isReplaying(): boolean {
    return this.#env.replaying;
  }

  /** Number of history events the current workflow task can see (deterministic). */
  get historyLength(): number {
    return this.#env.historyLen;
  }

  /** Whether the run has been asked to stop. */
  get isCanceled(): boolean {
    return this.#env.canceled;
  }

  get cancelReason(): string {
    return this.#env.cancelReason;
  }

  /** A context whose activities use opts. */
  withActivityOptions(opts: ActivityOptions): WorkflowContext {
    return new WorkflowContext(this.#env, opts, this.#noCancel);
  }

  /** A context whose waits and new steps ignore a cancel request (for clean-up). */
  withoutCancel(): WorkflowContext {
    return new WorkflowContext(this.#env, this.#opts, true);
  }

  #cancelable(): boolean {
    return !this.#noCancel;
  }

  #stopped(): boolean {
    return this.#env.canceled && !this.#noCancel;
  }

  /** A promise settled by a result event for seq. */
  #future<T>(seq: number): Promise<T> {
    let pending!: Pending;
    const p = new Promise<T>((resolve, reject) => {
      pending = { resolve: resolve as (v: unknown) => void, reject, cancelable: this.#cancelable(), settled: false };
    });
    p.catch(() => {}); // an ignored step must not crash the process
    this.#env.pending.set(seq, pending);
    return p;
  }

  /** Schedules an activity and returns its result. */
  executeActivity<T = unknown>(name: string, input?: unknown, opts?: ActivityOptions): Promise<T> {
    const e = this.#env;
    if (this.#stopped()) return rejected(new CanceledError());
    let raw: unknown;
    try {
      raw = toJSON(input);
    } catch (err) {
      return rejected(new Error(`encode input of activity ${name}: ${errMessage(err)}`));
    }
    const o = opts ?? this.#opts;
    const seq = e.nextSeq++;
    const p = this.#future<T>(seq);
    const c: Command = { type: "ScheduleActivity", seq, activity_name: name, input: raw };
    const rp = retryPolicy(o.retry);
    if (rp) c.retry_policy = rp;
    if (o.startToCloseTimeoutMs) c.start_to_close_timeout = msToNs(o.startToCloseTimeoutMs);
    if (o.heartbeatTimeoutMs) c.heartbeat_timeout = msToNs(o.heartbeatTimeoutMs);
    e.issue(c);
    return p;
  }

  /**
   * Starts a durable timer that resolves after ms. A duration <= 0 resolves
   * at once and records nothing.
   */
  sleep(ms: number): Promise<void> {
    if (this.#stopped()) return rejected(new CanceledError());
    const ns = msToNs(ms);
    if (ns <= 0) return Promise.resolve();
    const e = this.#env;
    const seq = e.nextSeq++;
    const p = this.#future<void>(seq);
    e.issue({ type: "StartTimer", seq, timer_duration: ns });
    return p;
  }

  /**
   * Starts a child workflow and returns its result (ADR-0030). The child is
   * a workflow of its own; it outlives a parent that closes first, and
   * cancelling the parent does not cancel it.
   */
  executeChild<T = unknown>(workflowType: string, input?: unknown, opts: ChildWorkflowOptions = {}): Promise<T> {
    const e = this.#env;
    if (this.#stopped()) return rejected(new CanceledError());
    let raw: unknown;
    try {
      raw = toJSON(input);
    } catch (err) {
      return rejected(new Error(`encode input of child workflow ${workflowType}: ${errMessage(err)}`));
    }
    const seq = e.nextSeq++;
    const id = opts.workflowId || `${e.info.workflowId}-child${seq}-${e.info.runId.slice(0, 8)}`;
    const p = this.#future<T>(seq);
    const c: Command = { type: "StartChildWorkflow", seq, child_workflow_id: id, workflow_type: workflowType, input: raw };
    if (opts.taskQueue) c.task_queue = opts.taskQueue;
    e.issue(c);
    return p;
  }

  /**
   * Closes the run and starts a new run of the same workflow ID with input
   * and a fresh history. Call it as `throw ctx.continueAsNew(x)` or let it
   * throw. Signals not yet seen make the server refuse the close and run
   * another task, so none are lost.
   */
  continueAsNew(input: unknown, opts: ContinueAsNewOptions = {}): never {
    throw new ContinueAsNew(toJSON(input), opts);
  }

  /** The channel for signals named name. */
  signal<T = unknown>(name: string): SignalChannel<T> {
    const e = this.#env;
    const queue = (): unknown[] => {
      let q = e.signals.get(name);
      if (!q) {
        q = [];
        e.signals.set(name, q);
      }
      return q;
    };
    const ctx = this;
    return {
      get length() {
        return queue().length;
      },
      tryReceive() {
        const q = queue();
        if (q.length === 0) return { ok: false };
        return { ok: true, value: q.shift() as T };
      },
      receive() {
        const q = queue();
        if (q.length > 0) return Promise.resolve(q.shift() as T);
        if (ctx.#stopped()) return rejected(new CanceledError());
        return new Promise<T>((resolve, reject) => {
          e.wait(
            () => queue().length > 0,
            () => resolve(queue().shift() as T),
            ctx.#cancelable(),
            reject,
          );
        });
      },
    };
  }

  /**
   * Waits until cond() is true, re-checking whenever the workflow makes
   * progress. With timeoutMs it also starts a durable timer and resolves
   * with cond() when either happens first (if cond wins, the timer stays
   * pending and its firing is ignored).
   */
  condition(cond: () => boolean, timeoutMs?: number): Promise<boolean> {
    let ok: boolean;
    try {
      ok = cond();
    } catch (err) {
      this.#env.fatal ??= new PanicError(err);
      return rejected(this.#env.fatal);
    }
    if (ok) return Promise.resolve(true);
    if (this.#stopped()) return rejected(new CanceledError());
    let timerFired = false;
    if (timeoutMs !== undefined) {
      this.sleep(timeoutMs).then(
        () => (timerFired = true),
        () => {},
      );
      if (msToNs(timeoutMs) <= 0) timerFired = true;
    }
    return new Promise<boolean>((resolve, reject) => {
      this.#env.wait(
        () => cond() || timerFired,
        () => resolve(cond()),
        this.#cancelable(),
        reject,
      );
    });
  }

  /**
   * Lets the code change while runs that started on the old code keep
   * replaying it (ADR-0027). Returns the recorded version, DEFAULT_VERSION
   * for a run that passed this point before the change, or max for a run
   * that reaches it now (recorded). A version outside [min, max] fails the
   * workflow task with a VersionError.
   */
  getVersion(changeId: string, min: number, max: number): number {
    const e = this.#env;
    if (min > max) {
      e.fatal ??= new PanicError(new Error(`getVersion("${changeId}"): min ${min} > max ${max}`));
      throw e.fatal;
    }
    let v = e.versions.get(changeId);
    if (v === undefined) {
      const recorded = e.markers.get(versionMarker(changeId));
      if (recorded !== undefined) {
        v = recorded;
        issueVersionMarker(e, changeId, v);
      } else if (e.replaying) {
        v = DEFAULT_VERSION;
      } else {
        v = max;
        issueVersionMarker(e, changeId, v);
      }
      e.versions.set(changeId, v);
    }
    if (v < min || v > max) {
      e.fatal ??= new VersionError(changeId, v, min, max, e.info.runId);
      throw e.fatal;
    }
    return v;
  }

  /**
   * Records a log line. Workers print it only when the code runs past the end
   * of recorded history, so a line normally appears once.
   */
  log(msg: string, attrs: Record<string, unknown> = {}): void {
    const e = this.#env;
    e.logs.push({ msg, attrs, replaying: e.replaying });
  }
}

function issueVersionMarker(e: Env, changeId: string, v: number): void {
  e.issue({ type: "RecordMarker", marker_name: versionMarker(changeId), input: { version: v } });
}

function rejected<T>(err: unknown): Promise<T> {
  const p = Promise.reject(err) as Promise<T>;
  p.catch(() => {});
  return p;
}
