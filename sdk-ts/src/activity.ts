// The API available to activity implementations. Activities run real side
// effects (model calls, tools) and may run more than once (at-least-once,
// ADR-0003): side-effecting activities should pass info.idempotencyKey on.

import { ApplicationFailure } from "./workflow.ts";

export interface ActivityInfo {
  workflowId: string;
  runId: string;
  activityName: string;
  seq: number;
  attempt: number;
  /** Identical for every attempt of this activity. */
  idempotencyKey: string;
  /** When the server stops waiting for this attempt (start-to-close). */
  deadline: Date;
}

export interface ActivityContext {
  readonly info: ActivityInfo;
  /**
   * Aborted when the attempt's start-to-close deadline passes, when the
   * worker learns from a heartbeat that the server gave the attempt up, or
   * when the worker shuts down. Pass it to fetch and other cancellable calls.
   */
  readonly signal: AbortSignal;
}

/** An activity implementation. */
export type ActivityFn<In = any, Out = any> = (ctx: ActivityContext, input: In) => Promise<Out> | Out;

/** An error that fails the activity at once, without retries. */
export function nonRetryable(message: string, opts: { type?: string; details?: string; cause?: unknown } = {}): ApplicationFailure {
  return new ApplicationFailure(message, { ...opts, nonRetryable: true });
}

export { ApplicationFailure };
