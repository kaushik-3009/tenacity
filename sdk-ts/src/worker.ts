// A worker hosts workflow and activity implementations and runs the tasks it
// leases from the server (the same protocol as sdk/worker in Go).

import { hostname } from "node:os";
import type { ActivityTask, Event, Failure, WorkflowTask } from "./api.ts";
import { Code, FailureType, isCode } from "./api.ts";
import type { ActivityContext, ActivityFn } from "./activity.ts";
import { Client } from "./client.ts";
import { NonDeterminismError, replay } from "./replay.ts";
import type { WorkflowFn } from "./workflow.ts";
import { ApplicationFailure, PanicError, VersionError, errMessage } from "./workflow.ts";

export interface Logger {
  info(msg: string, attrs?: Record<string, unknown>): void;
  warn(msg: string, attrs?: Record<string, unknown>): void;
  error(msg: string, attrs?: Record<string, unknown>): void;
}

/** Logs one JSON object per line to stderr. */
export const jsonLogger: Logger = {
  info: (msg, attrs) => log("INFO", msg, attrs),
  warn: (msg, attrs) => log("WARN", msg, attrs),
  error: (msg, attrs) => log("ERROR", msg, attrs),
};

function log(level: string, msg: string, attrs: Record<string, unknown> = {}): void {
  process.stderr.write(JSON.stringify({ time: new Date().toISOString(), level, msg, ...attrs }) + "\n");
}

export const silentLogger: Logger = { info() {}, warn() {}, error() {} };

export interface WorkerOptions {
  taskQueue?: string;
  /** Default: hostname:pid. */
  workerId?: string;
  /** Concurrent workflow-task polls (default 2). */
  workflowPollers?: number;
  /** Concurrent activity polls, which is also the most activities run at once (default 4). */
  activityPollers?: number;
  logger?: Logger;
}

/** Polls one task queue and runs its workflows and activities. */
export class Worker {
  readonly client: Client;
  readonly taskQueue: string;
  readonly workerId: string;
  readonly #opts: Required<Omit<WorkerOptions, "taskQueue" | "workerId">>;
  readonly #workflows = new Map<string, WorkflowFn>();
  readonly #activities = new Map<string, ActivityFn>();
  #stop: AbortController | undefined;

  constructor(client: Client | string, opts: WorkerOptions = {}) {
    this.client = typeof client === "string" ? new Client(client) : client;
    this.taskQueue = opts.taskQueue ?? "default";
    this.workerId = opts.workerId ?? `${hostname()}:${process.pid}`;
    this.#opts = {
      workflowPollers: opts.workflowPollers ?? 2,
      activityPollers: opts.activityPollers ?? 4,
      logger: opts.logger ?? jsonLogger,
    };
  }

  registerWorkflow<In, Out>(name: string, fn: WorkflowFn<In, Out>): this {
    this.#workflows.set(name, fn as WorkflowFn);
    return this;
  }

  registerActivity<In, Out>(name: string, fn: ActivityFn<In, Out>): this {
    this.#activities.set(name, fn as ActivityFn);
    return this;
  }

  /** The registered workflow functions, for offline replay checks. */
  workflows(): ReadonlyMap<string, WorkflowFn> {
    return this.#workflows;
  }

  /**
   * Polls until signal aborts or shutdown() is called. In-flight tasks are
   * abandoned then; their leases expire and they run again elsewhere (the
   * same path as a crash).
   */
  async run(signal?: AbortSignal): Promise<void> {
    const stop = new AbortController();
    this.#stop = stop;
    const onAbort = () => stop.abort();
    signal?.addEventListener("abort", onAbort, { once: true });
    if (signal?.aborted) stop.abort();
    const loops: Promise<void>[] = [];
    for (let i = 0; i < this.#opts.workflowPollers; i++) loops.push(this.#loop(stop.signal, (s) => this.#pollWorkflow(s)));
    for (let i = 0; i < this.#opts.activityPollers; i++) loops.push(this.#loop(stop.signal, (s) => this.#pollActivity(s)));
    try {
      await Promise.all(loops);
    } finally {
      signal?.removeEventListener("abort", onAbort);
    }
  }

  shutdown(): void {
    this.#stop?.abort();
  }

  async #loop(signal: AbortSignal, once: (s: AbortSignal) => Promise<void>): Promise<void> {
    let backoff = 100;
    while (!signal.aborted) {
      try {
        await once(signal);
        backoff = 100;
      } catch (err) {
        if (signal.aborted) return;
        this.#opts.logger.warn("poll error", { err: errMessage(err) });
        await sleep(backoff, signal);
        backoff = Math.min(backoff * 2, 5000);
      }
    }
  }

  async #pollWorkflow(signal: AbortSignal): Promise<void> {
    const t = await this.client.pollWorkflowTask(this.taskQueue, this.workerId, signal);
    if (t) await this.processWorkflowTask(t);
  }

  async #pollActivity(signal: AbortSignal): Promise<void> {
    const t = await this.client.pollActivityTask(this.taskQueue, this.workerId, signal);
    if (t) await this.processActivityTask(t, signal);
  }

  /** Replays the task's history and reports the outcome. */
  async processWorkflowTask(t: WorkflowTask): Promise<void> {
    const fn = this.#workflows.get(t.workflow_type);
    if (!fn) {
      return this.#failWF(t, { type: FailureType.UnknownType, message: "workflow type not registered: " + t.workflow_type });
    }
    let history: Event[] = t.history;
    if ((t.history_start ?? 1) > 1) {
      try {
        history = (await this.client.workflowTaskHistory({ task_id: t.task_id, lease_token: t.lease_token })).events;
      } catch (err) {
        // Not the workflow's fault: drop the task; its lease expires and it is dispatched again.
        if (!ignorable(err)) throw err;
        return;
      }
    }
    const info = { workflowId: t.workflow_id, runId: t.run_id, workflowType: t.workflow_type, taskQueue: t.task_queue };
    const logger = this.#opts.logger;
    let res;
    try {
      res = await replay(fn, info, history, {
        onTask: (tt) => {
          for (const l of tt.logs) {
            if (!l.replaying) logger.info(l.msg, { workflow_id: t.workflow_id, run_id: t.run_id, ...l.attrs });
          }
        },
      });
    } catch (err) {
      const f: Failure = { type: FailureType.Internal, message: errMessage(err) };
      if (err instanceof VersionError) {
        f.type = FailureType.UnsupportedVersion;
        logger.error("unsupported workflow version", { workflow_id: t.workflow_id, change: err.changeId, version: err.version });
      } else if (err instanceof NonDeterminismError) {
        f.type = FailureType.NonDeterminism;
        logger.error("non-determinism detected", { workflow_id: t.workflow_id, diff: err.message });
      } else if (err instanceof PanicError) {
        f.type = FailureType.Panic;
        f.details = err.stack_;
      }
      return this.#failWF(t, f);
    }
    try {
      await this.client.completeWorkflowTask({
        task_id: t.task_id,
        lease_token: t.lease_token,
        worker_id: this.workerId,
        seen_event_id: res.seenEventId,
        commands: res.commands,
      });
    } catch (err) {
      if (!ignorable(err)) throw err;
    }
  }

  async #failWF(t: WorkflowTask, failure: Failure): Promise<void> {
    try {
      await this.client.failWorkflowTask({ task_id: t.task_id, lease_token: t.lease_token, failure });
    } catch (err) {
      if (!ignorable(err)) throw err;
    }
  }

  /** Runs the activity and reports the outcome. */
  async processActivityTask(t: ActivityTask, workerSignal?: AbortSignal): Promise<void> {
    const fn = this.#activities.get(t.activity_name);
    if (!fn) {
      // Retryable: another worker on the queue may have it registered.
      return this.#failAct(t, { type: FailureType.UnknownType, message: "activity not registered: " + t.activity_name });
    }
    const timeoutMs = t.start_to_close_timeout / 1e6;
    const deadline = new Date(Date.now() + timeoutMs);
    const abort = new AbortController();
    const timer = setTimeout(() => abort.abort(new Error("start-to-close timeout")), timeoutMs);
    const onWorkerAbort = () => abort.abort(new Error("worker shutting down"));
    workerSignal?.addEventListener("abort", onWorkerAbort, { once: true });
    const stopHB = this.#heartbeat(t, abort);
    const ctx: ActivityContext = {
      info: {
        workflowId: t.workflow_id,
        runId: t.run_id,
        activityName: t.activity_name,
        seq: t.seq,
        attempt: t.attempt,
        idempotencyKey: t.idempotency_key,
        deadline,
      },
      signal: abort.signal,
    };
    let result: unknown;
    let failure: Failure | undefined;
    try {
      result = await fn(ctx, t.input);
    } catch (err) {
      failure = { type: FailureType.Application, message: errMessage(err) };
      if (err instanceof ApplicationFailure) {
        failure.type = err.type;
        if (err.details) failure.details = err.details;
        if (err.nonRetryable) failure.non_retryable = true;
      }
    } finally {
      clearTimeout(timer);
      stopHB();
      workerSignal?.removeEventListener("abort", onWorkerAbort);
    }
    if (workerSignal?.aborted) return; // abandoned; the lease expires
    if (failure) return this.#failAct(t, failure);
    let json: unknown;
    try {
      json = JSON.parse(JSON.stringify(result === undefined ? null : result));
    } catch (err) {
      return this.#failAct(t, { type: FailureType.Application, message: "encode result: " + errMessage(err), non_retryable: true });
    }
    try {
      await this.client.completeActivityTask({ task_id: t.task_id, lease_token: t.lease_token, result: json });
    } catch (err) {
      if (!ignorable(err)) throw err;
    }
  }

  async #failAct(t: ActivityTask, failure: Failure): Promise<void> {
    try {
      await this.client.failActivityTask({ task_id: t.task_id, lease_token: t.lease_token, failure });
    } catch (err) {
      if (!ignorable(err)) throw err;
    }
  }

  /**
   * Heartbeats every heartbeat_timeout/3 while the activity runs, so a dead
   * worker process is detected quickly. If the server says the lease is gone,
   * the activity's signal is aborted. Returns a stop function.
   */
  #heartbeat(t: ActivityTask, abort: AbortController): () => void {
    const hb = (t.heartbeat_timeout ?? 0) / 1e6;
    if (hb <= 0) return () => {};
    const every = Math.max(hb / 3, 10);
    const id = setInterval(() => {
      this.client.heartbeat({ task_id: t.task_id, lease_token: t.lease_token }).catch((err: unknown) => {
        if (isCode(err, Code.StaleLease)) {
          this.#opts.logger.warn("activity lease lost; cancelling", { task: t.task_id, activity: t.activity_name });
          abort.abort(new Error("activity lease lost"));
          clearInterval(id);
        } else if (!abort.signal.aborted) {
          this.#opts.logger.warn("heartbeat failed", { task: t.task_id, err: errMessage(err) });
        }
      });
    }, every);
    return () => clearInterval(id);
  }
}

/**
 * A stale lease means another attempt owns the task now, and
 * unhandled_events means the server re-dispatched it with newer history:
 * neither is a worker error.
 */
function ignorable(err: unknown): boolean {
  return isCode(err, Code.StaleLease) || isCode(err, Code.UnhandledEvents);
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const id = setTimeout(done, ms);
    function done() {
      clearTimeout(id);
      signal.removeEventListener("abort", done);
      resolve();
    }
    signal.addEventListener("abort", done, { once: true });
  });
}
