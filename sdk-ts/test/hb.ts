// History builder for tests, like hb in sdk/workflow/replay_test.go.

import type { Event } from "../src/api.ts";
import type { WorkflowFn } from "../src/workflow.ts";
import { replay } from "../src/replay.ts";
import type { ReplayResult } from "../src/replay.ts";

export const info = { workflowId: "wf", runId: "run", workflowType: "W", taskQueue: "q" };

export class HB {
  evs: Event[] = [];

  add(ev: Omit<Event, "id" | "time">): this {
    const id = this.evs.length + 1;
    this.evs.push({ ...ev, id, time: new Date((1_700_000_000 + id) * 1000).toISOString() } as Event);
    return this;
  }
  started(input: unknown, extra: Partial<Event> = {}): this {
    return this.add({ type: "WorkflowStarted", input, ...extra });
  }
  wtc(seen: number): this {
    return this.add({ type: "WorkflowTaskCompleted", seen_event_id: seen });
  }
  sched(seq: number, name: string, input: unknown): this {
    return this.add({ type: "ActivityScheduled", seq, activity_name: name, input });
  }
  done(seq: number, result: unknown): this {
    return this.add({ type: "ActivityCompleted", seq, result });
  }
  failed(seq: number, msg: string): this {
    return this.add({ type: "ActivityFailed", seq, attempt: 3, failure: { message: msg } });
  }
  timerStarted(seq: number, ns: number): this {
    return this.add({ type: "TimerStarted", seq, timer_duration: ns });
  }
  timerFired(seq: number): this {
    return this.add({ type: "TimerFired", seq });
  }
  signal(name: string, payload: unknown): this {
    return this.add({ type: "SignalReceived", signal_name: name, input: payload });
  }
  cancelRequested(reason: string): this {
    return this.add({ type: "WorkflowCancelRequested", failure: { type: "Canceled", message: reason } });
  }
  marker(changeId: string, v: number): this {
    return this.add({ type: "MarkerRecorded", marker_name: "version/" + changeId, input: { version: v } });
  }
  childSched(seq: number, type: string, id: string, input: unknown): this {
    return this.add({ type: "ChildWorkflowScheduled", seq, workflow_type: type, child_workflow_id: id, task_queue: "q", input });
  }
  childStarted(seq: number, id: string): this {
    return this.add({ type: "ChildWorkflowStarted", seq, child_workflow_id: id, child_run_id: "child-run" });
  }
  childDone(seq: number, id: string, result: unknown): this {
    return this.add({ type: "ChildWorkflowCompleted", seq, child_workflow_id: id, child_run_id: "child-run", child_status: "COMPLETED", result });
  }
  last(): number {
    return this.evs.length;
  }
}

export function run(fn: WorkflowFn, h: HB): Promise<ReplayResult> {
  return replay(fn, info, h.evs);
}

export const SECOND = 1e9;
export const HOUR = 3600 * SECOND;
