// Wire types shared with the server (api/api.go). Field names are the JSON
// names. Durations are integer nanoseconds and times are RFC 3339 strings,
// exactly as Go encodes them.

export type Status = "RUNNING" | "COMPLETED" | "FAILED" | "CANCELED" | "TERMINATED" | "CONTINUED_AS_NEW";

export type EventType =
  | "WorkflowStarted"
  | "WorkflowTaskCompleted"
  | "ActivityScheduled"
  | "ActivityAttemptFailed"
  | "ActivityCompleted"
  | "ActivityFailed"
  | "TimerStarted"
  | "TimerFired"
  | "SignalReceived"
  | "WorkflowCompleted"
  | "WorkflowFailed"
  | "MarkerRecorded"
  | "WorkflowCancelRequested"
  | "WorkflowTerminated"
  | "WorkflowContinuedAsNew"
  | "ChildWorkflowScheduled"
  | "ChildWorkflowStarted"
  | "ChildWorkflowCompleted"
  | "ChildWorkflowFailed";

export type CommandType =
  | "ScheduleActivity"
  | "StartTimer"
  | "CompleteWorkflow"
  | "FailWorkflow"
  | "RecordMarker"
  | "StartChildWorkflow"
  | "ContinueAsNew";

/** A JSON value as it travels on the wire. */
export type JSONValue = null | boolean | number | string | JSONValue[] | { [key: string]: JSONValue };

export interface Failure {
  message: string;
  type?: string;
  non_retryable?: boolean;
  details?: string;
}

export interface RetryPolicy {
  initial_interval?: number;
  backoff_coefficient?: number;
  maximum_interval?: number;
  maximum_attempts?: number;
}

export interface ParentRef {
  workflow_id: string;
  run_id: string;
  seq: number;
}

/** One history event. Which fields are set depends on `type`. */
export interface Event {
  id: number;
  type: EventType;
  time: string;
  workflow_type?: string;
  task_queue?: string;
  input?: unknown;
  seen_event_id?: number;
  worker_id?: string;
  seq?: number;
  activity_name?: string;
  idempotency_key?: string;
  retry_policy?: RetryPolicy;
  start_to_close_timeout?: number;
  heartbeat_timeout?: number;
  attempt?: number;
  result?: unknown;
  failure?: Failure;
  timer_duration?: number;
  fire_at?: string;
  signal_name?: string;
  marker_name?: string;
  continued_from_run_id?: string;
  parent?: ParentRef;
  schedule_id?: string;
  new_run_id?: string;
  child_workflow_id?: string;
  child_run_id?: string;
  child_status?: Status;
}

/** A command issued by workflow code. `input` and `result` are JSON values. */
export interface Command {
  type: CommandType;
  seq?: number;
  activity_name?: string;
  input?: unknown;
  retry_policy?: RetryPolicy;
  start_to_close_timeout?: number;
  heartbeat_timeout?: number;
  timer_duration?: number;
  result?: unknown;
  failure?: Failure;
  marker_name?: string;
  child_workflow_id?: string;
  workflow_type?: string;
  task_queue?: string;
}

export interface WorkflowTask {
  task_id: number;
  lease_token: number;
  run_id: string;
  workflow_id: string;
  workflow_type: string;
  task_queue: string;
  attempt: number;
  history: Event[];
  history_start?: number;
}

export interface ActivityTask {
  task_id: number;
  lease_token: number;
  run_id: string;
  workflow_id: string;
  seq: number;
  activity_name: string;
  input?: unknown;
  attempt: number;
  idempotency_key: string;
  start_to_close_timeout: number;
  heartbeat_timeout?: number;
  visible_at?: string;
  dispatched_at?: string;
}

export interface RunInfo {
  workflow_id: string;
  run_id: string;
  workflow_type: string;
  task_queue: string;
  tenant: string;
  status: Status;
  next_event_id: number;
  result?: unknown;
  failure?: Failure;
  last_task_failure?: Failure;
  created_at: string;
  closed_at?: string;
  parent?: ParentRef;
}

export interface HistoryResponse {
  run_id: string;
  events: Event[];
}

export type OverlapPolicy = "skip" | "allow";

export interface ScheduleSpec {
  cron?: string;
  /** Interval in nanoseconds. */
  every?: number;
}

export interface Schedule {
  schedule_id: string;
  spec: ScheduleSpec;
  workflow_type: string;
  task_queue: string;
  tenant?: string;
  input?: unknown;
  overlap?: OverlapPolicy;
  paused?: boolean;
  next_fire_at?: string;
  last_fire_at?: string;
  last_workflow_id?: string;
  fires?: number;
  skips?: number;
  created_at?: string;
}

/** Failure types produced by the engine (api.Failure*). */
export const FailureType = {
  Application: "ApplicationError",
  Timeout: "StartToCloseTimeout",
  Heartbeat: "HeartbeatTimeout",
  NonDeterminism: "NonDeterminism",
  Panic: "Panic",
  UnsupportedVersion: "UnsupportedVersion",
  UnknownType: "UnknownType",
  Canceled: "Canceled",
  Terminated: "Terminated",
  Internal: "Internal",
  ChildStart: "ChildWorkflowStartFailed",
} as const;

/** Error codes returned by the server (api.Code*). */
export const Code = {
  NotFound: "not_found",
  AlreadyStarted: "already_started",
  StaleLease: "stale_lease",
  Conflict: "conflict",
  BadRequest: "bad_request",
  NotRunning: "not_running",
  UnhandledEvents: "unhandled_events",
  Internal: "internal",
  NotOwner: "not_owner",
  Unavailable: "unavailable",
  Unauthenticated: "unauthenticated",
  PermissionDenied: "permission_denied",
} as const;

/** An error body returned by the server. */
export class TenacityError extends Error {
  readonly code: string;
  readonly status: number;
  constructor(code: string, message: string, status = 0) {
    super(`${code}: ${message}`);
    this.name = "TenacityError";
    this.code = code;
    this.status = status;
  }
}

/** Reports whether err is a server error with the given code. */
export function isCode(err: unknown, code: string): boolean {
  return err instanceof TenacityError && err.code === code;
}

export const EVENT_COMMAND = new Set<EventType>([
  "ActivityScheduled",
  "TimerStarted",
  "WorkflowCompleted",
  "WorkflowFailed",
  "MarkerRecorded",
  "ChildWorkflowScheduled",
  "WorkflowContinuedAsNew",
]);

export const EVENT_RESULT = new Set<EventType>([
  "ActivityCompleted",
  "ActivityFailed",
  "TimerFired",
  "SignalReceived",
  "WorkflowCancelRequested",
  "ChildWorkflowCompleted",
  "ChildWorkflowFailed",
]);

export function isTerminalEvent(t: EventType): boolean {
  return t === "WorkflowCompleted" || t === "WorkflowFailed" || t === "WorkflowTerminated" || t === "WorkflowContinuedAsNew";
}

export function eventTypeFor(c: CommandType): EventType {
  switch (c) {
    case "ScheduleActivity":
      return "ActivityScheduled";
    case "StartTimer":
      return "TimerStarted";
    case "CompleteWorkflow":
      return "WorkflowCompleted";
    case "FailWorkflow":
      return "WorkflowFailed";
    case "RecordMarker":
      return "MarkerRecorded";
    case "StartChildWorkflow":
      return "ChildWorkflowScheduled";
    case "ContinueAsNew":
      return "WorkflowContinuedAsNew";
  }
}

/** Milliseconds to the nanoseconds Go's time.Duration uses on the wire. */
export function msToNs(ms: number): number {
  return Math.round(ms * 1e6);
}

/** The idempotency key of an activity, identical on every attempt. */
export function idempotencyKey(workflowId: string, runId: string, seq: number): string {
  return `${workflowId}/${runId}/${seq}`;
}
