// HTTP client for the Tenacity server (the same API as sdk/client in Go).

import type {
  ActivityTask,
  Command,
  Failure,
  HistoryResponse,
  RunInfo,
  Schedule,
  Status,
  WorkflowTask,
} from "./api.ts";
import { Code, TenacityError } from "./api.ts";

export interface ClientOptions {
  /** Sent as "Authorization: Bearer <apiKey>". Default: $TENACITY_API_KEY. */
  apiKey?: string;
  /** Replaces the global fetch (tests). */
  fetch?: typeof fetch;
}

export interface StartOptions {
  taskQueue?: string;
  tenant?: string;
}

/**
 * Talks to a Tenacity server, or to a cluster given as a comma-separated
 * list of node URLs: any node accepts any request, and the client moves to
 * the next node when one is unreachable or answers "unavailable".
 */
export class Client {
  readonly #bases: string[];
  #next = 0;
  readonly #apiKey: string;
  readonly #fetch: typeof fetch;

  constructor(servers: string, opts: ClientOptions = {}) {
    this.#bases = servers
      .split(",")
      .map((s) => s.trim().replace(/\/+$/, ""))
      .filter((s) => s !== "");
    if (this.#bases.length === 0) throw new Error("no server URL");
    this.#apiKey = (opts.apiKey ?? process.env.TENACITY_API_KEY ?? "").trim();
    this.#fetch = opts.fetch ?? fetch;
  }

  async #do<T>(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<{ status: number; data: T | undefined }> {
    const payload = body === undefined ? undefined : JSON.stringify(body);
    const n = this.#bases.length;
    const start = this.#next;
    for (let i = 0; ; i++) {
      const base = this.#bases[(start + i) % n]!;
      try {
        return await this.#once<T>(base, method, path, payload, signal);
      } catch (err) {
        const failover =
          !signal?.aborted && (!(err instanceof TenacityError) || err.code === Code.Unavailable) && i + 1 < n;
        if (!failover) throw err;
        this.#next = (start + i + 1) % n;
      }
    }
  }

  async #once<T>(base: string, method: string, path: string, payload: string | undefined, signal?: AbortSignal) {
    const headers: Record<string, string> = {};
    if (payload !== undefined) headers["Content-Type"] = "application/json";
    if (this.#apiKey) headers["Authorization"] = "Bearer " + this.#apiKey;
    const init: RequestInit = { method, headers };
    if (payload !== undefined) init.body = payload;
    if (signal) init.signal = signal;
    const resp = await this.#fetch(base + path, init);
    if (resp.status === 204) return { status: 204, data: undefined };
    const text = await resp.text();
    if (resp.status >= 300) {
      let code = "";
      let message = text.trim();
      try {
        const e = JSON.parse(text) as { code?: string; message?: string };
        if (e.code) {
          code = e.code;
          message = e.message ?? "";
        }
      } catch {
        // not a JSON error body
      }
      if (code) throw new TenacityError(code, message, resp.status);
      throw new Error(`http ${resp.status}: ${message}`);
    }
    return { status: resp.status, data: (text ? JSON.parse(text) : undefined) as T | undefined };
  }

  // ---- workflows ----

  /** Starts a workflow and returns its run ID. */
  async start(workflowId: string, workflowType: string, input: unknown = null, opts: StartOptions = {}): Promise<string> {
    const req: Record<string, unknown> = {
      workflow_id: workflowId,
      workflow_type: workflowType,
      task_queue: opts.taskQueue ?? "default",
      input: input === undefined ? null : input,
    };
    if (opts.tenant) req.tenant = opts.tenant;
    const { data } = await this.#do<{ run_id: string }>("POST", "/v1/workflows", req);
    return data!.run_id;
  }

  /** The latest run of a workflow. */
  async describe(workflowId: string): Promise<RunInfo> {
    return (await this.#do<RunInfo>("GET", "/v1/workflows/" + encodeURIComponent(workflowId))).data!;
  }

  /** The history of a workflow's latest run, or of the run runId. */
  async history(workflowId: string, runId?: string): Promise<HistoryResponse> {
    const q = runId ? "?run_id=" + encodeURIComponent(runId) : "";
    return (await this.#do<HistoryResponse>("GET", "/v1/workflows/" + encodeURIComponent(workflowId) + "/history" + q)).data!;
  }

  async list(opts: { status?: Status; limit?: number } = {}): Promise<RunInfo[]> {
    const q = new URLSearchParams();
    if (opts.status) q.set("status", opts.status);
    if (opts.limit) q.set("limit", String(opts.limit));
    const { data } = await this.#do<{ runs: RunInfo[] }>("GET", "/v1/workflows?" + q.toString());
    return data?.runs ?? [];
  }

  async signal(workflowId: string, name: string, payload: unknown = null): Promise<void> {
    await this.#do("POST", "/v1/workflows/" + encodeURIComponent(workflowId) + "/signal", { name, payload });
  }

  /** Asks the open run to stop; it sees CanceledError (ADR-0029). */
  async cancel(workflowId: string, reason = ""): Promise<void> {
    await this.#do("POST", "/v1/workflows/" + encodeURIComponent(workflowId) + "/cancel", reason ? { reason } : {});
  }

  /** Closes the open run at once, without running workflow code. */
  async terminate(workflowId: string, reason = ""): Promise<void> {
    await this.#do("POST", "/v1/workflows/" + encodeURIComponent(workflowId) + "/terminate", reason ? { reason } : {});
  }

  /**
   * Waits until the workflow's latest run is closed (following
   * continue-as-new to the last run) and returns it.
   */
  async waitForClose(workflowId: string, opts: { intervalMs?: number; signal?: AbortSignal } = {}): Promise<RunInfo> {
    const every = opts.intervalMs ?? 200;
    for (;;) {
      const info = await this.describe(workflowId);
      if (info.status !== "RUNNING") return info;
      opts.signal?.throwIfAborted();
      await new Promise((r) => setTimeout(r, every));
    }
  }

  /**
   * Waits for the workflow to complete and returns its result; throws a
   * WorkflowFailedError if it closed any other way.
   */
  async result<T = unknown>(workflowId: string, opts: { intervalMs?: number; signal?: AbortSignal } = {}): Promise<T> {
    const info = await this.waitForClose(workflowId, opts);
    if (info.status !== "COMPLETED") throw new WorkflowFailedError(info);
    return info.result as T;
  }

  // ---- schedules (ADR-0030) ----

  async createSchedule(s: Schedule): Promise<Schedule> {
    return (await this.#do<Schedule>("POST", "/v1/schedules", s)).data!;
  }

  async getSchedule(id: string): Promise<Schedule> {
    return (await this.#do<Schedule>("GET", "/v1/schedules/" + encodeURIComponent(id))).data!;
  }

  async listSchedules(): Promise<Schedule[]> {
    return (await this.#do<{ schedules: Schedule[] }>("GET", "/v1/schedules")).data?.schedules ?? [];
  }

  async deleteSchedule(id: string): Promise<void> {
    await this.#do("DELETE", "/v1/schedules/" + encodeURIComponent(id));
  }

  async pauseSchedule(id: string, paused = true): Promise<void> {
    await this.#do("POST", "/v1/schedules/" + encodeURIComponent(id) + (paused ? "/pause" : "/unpause"));
  }

  /** Fires the schedule now and returns the workflow ID it started. */
  async triggerSchedule(id: string): Promise<string> {
    const { data } = await this.#do<{ workflow_id: string }>("POST", "/v1/schedules/" + encodeURIComponent(id) + "/trigger");
    return data?.workflow_id ?? "";
  }

  // ---- worker RPCs ----

  async pollWorkflowTask(taskQueue: string, workerId: string, signal?: AbortSignal): Promise<WorkflowTask | undefined> {
    return (await this.#do<WorkflowTask>("POST", "/v1/tasks/workflow/poll", { task_queue: taskQueue, worker_id: workerId }, signal)).data;
  }

  async completeWorkflowTask(req: { task_id: number; lease_token: number; worker_id: string; seen_event_id: number; commands: Command[] }): Promise<void> {
    await this.#do("POST", "/v1/tasks/workflow/complete", req);
  }

  async failWorkflowTask(req: { task_id: number; lease_token: number; failure: Failure }): Promise<void> {
    await this.#do("POST", "/v1/tasks/workflow/fail", req);
  }

  /** The full history of a leased workflow task's run (when only a tail was sent). */
  async workflowTaskHistory(req: { task_id: number; lease_token: number }): Promise<HistoryResponse> {
    return (await this.#do<HistoryResponse>("POST", "/v1/tasks/workflow/history", req)).data!;
  }

  async pollActivityTask(taskQueue: string, workerId: string, signal?: AbortSignal): Promise<ActivityTask | undefined> {
    return (await this.#do<ActivityTask>("POST", "/v1/tasks/activity/poll", { task_queue: taskQueue, worker_id: workerId }, signal)).data;
  }

  async completeActivityTask(req: { task_id: number; lease_token: number; result: unknown }): Promise<void> {
    await this.#do("POST", "/v1/tasks/activity/complete", req);
  }

  async failActivityTask(req: { task_id: number; lease_token: number; failure: Failure }): Promise<void> {
    await this.#do("POST", "/v1/tasks/activity/fail", req);
  }

  async heartbeat(req: { task_id: number; lease_token: number }): Promise<void> {
    await this.#do("POST", "/v1/tasks/activity/heartbeat", req);
  }
}

/** A workflow closed without completing. */
export class WorkflowFailedError extends Error {
  readonly run: RunInfo;
  constructor(run: RunInfo) {
    const f = run.failure;
    super(`workflow ${run.workflow_id} ${run.status}` + (f ? `: ${f.type ? f.type + ": " : ""}${f.message}` : ""));
    this.name = "WorkflowFailedError";
    this.run = run;
  }
}
