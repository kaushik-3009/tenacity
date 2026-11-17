# ADR-0005: Transport — HTTP/JSON first, gRPC when the Python SDK lands

Status: Accepted (2026-11-17)

## Decision
Workers, CLI and clients talk to the server over HTTP/1.1 + JSON using `net/http`. Long poll
= a request held open up to 30s (configurable), answered with 200 + task or 204 on timeout.
Every mutating request is idempotent or fenced (lease token / expected event id), so client
retries are safe.

## Rationale
* No code generation toolchain needed (no `protoc`), debuggable with `curl`.
* The hot path costs are store fsyncs, not serialization. M6 will profile and record
  JSON encode/decode share of CPU before claiming otherwise.
* The API is defined by Go types in `api/` with explicit versioned paths (`/v1/...`), so
  moving to gRPC (protobuf messages mirroring those types) is mechanical.

## When we revisit
* Python SDK (stretch): gRPC gives typed cross-language stubs and streaming for heartbeats.
* If profiling shows serialization >15% of server CPU at benchmark load.
