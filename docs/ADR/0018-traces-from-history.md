# ADR-0018: OpenTelemetry traces derived from history

Status: Accepted (2026-11-18)

## Context
M5 asks for OpenTelemetry traces of agent runs. A run can last days, cross worker and
server crashes, retry activities, and wait on people. Live instrumentation (start a span
when a worker picks up a task, end it when the task completes) has problems here:
* **Crashes.** A span open in a crashed process is lost.
* **Fragmentation.** A run that spans many worker processes ends up as many disconnected
  traces, unless the trace context is stored somewhere durable.
* **Waits.** Time spent waiting (timers, approvals, queueing) belongs to no process, so no
  process records it.

The history already records every step with its time (ADR-0004).

## Decision
1. **Spans are computed from history.** `sdk/tracing.FromHistory` maps:
   * the run to a root span (WorkflowStarted to the terminal event, or to "now" while
     open);
   * each activity to a child span from Scheduled to Completed/Failed, with attempt
     count and failure status. The span covers queueing and retries, because that is
     what the workflow waited for;
   * each timer to a child span from Started to Fired;
   * each signal to an event on the root span.

   A step still running gets `tenacity.open=true`. A step unfinished when the run closed
   (for example a timeout timer that lost the race) ends with the run and is marked
   `tenacity.unfinished_at_close`.
2. **Domain enrichers.** `agent.TraceEnricher`:
   * turns LLM activities into client spans named `chat <model>`, with the OpenTelemetry
     GenAI attributes (`gen_ai.request.model`, `gen_ai.usage.input_tokens`,
     `gen_ai.usage.output_tokens`, `gen_ai.response.finish_reasons`, ...) and whether a
     failed call was billed;
   * adds one span per approval wait, with its decision and who made it;
   * adds token totals to the root span.
3. **Deterministic IDs.** Trace ID = hash(run ID); span ID = hash(run ID, step key).
   Exporting a run again, for example after it has progressed, produces the same IDs.
4. **Wire format.** The OTLP/HTTP JSON encoding of `ExportTraceServiceRequest` is built
   by hand and posted to any collector (`tenacity trace ID -otlp
   http://host:4318/v1/traces`). This adds no dependency on the OpenTelemetry Go SDK. The
   format is the protocol's stable JSON mapping, so Jaeger, Tempo and the Collector
   accept it.

## Consequences / limitations
* **Pull, not push.** Traces are exported on demand (`tenacity trace`), not streamed. A
  live view needs a periodic exporter. Deterministic IDs make re-exporting safe, but that
  exporter is not built.
* **No per-attempt spans.** History records the scheduled and final events of an activity,
  not each attempt's start. Attempt count is an attribute.
* **Worker-side spans are not linked.** Spans from inside activities (e.g. HTTP client
  instrumentation) are not linked to these spans. The activity span ID is computable from
  run ID and seq, so an activity could pass it as a `traceparent` header; that is not
  wired up.
* **Payloads are truncated.** Signal payloads go into attributes cut to 512 bytes;
  prompts and responses are not exported (they can be large or sensitive).
