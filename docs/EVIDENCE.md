# Evidence log

Every number that may appear on a resume or in the write-up must have an entry here. An entry
records: date, commit SHA, hardware, config, the exact command, input size, the raw result
(pasted, not paraphrased) and limitations. Numbers that aren't here are not claims.

Status legend: **measured** (a real run, output pasted) · **pending** (harness exists, run
not done yet) · **pending-infra** (needs infrastructure we don't have; local harness only).

## Hardware (dev machine, "LAPTOP-A")
* CPU: Intel Core i5-10300H @ 2.50GHz, 4 cores / 8 threads (Go reports GOMAXPROCS=8)
* RAM: 15.9 GiB
* Disks: Samsung MZVLB256HBHQ-000L2 (NVMe SSD, holds C: and `%TEMP%`);
  Seagate ST1000LM035 (SATA HDD, holds D: and the repo).
  **Benchmarks and tests use `t.TempDir()`/`b.TempDir()` → `%TEMP%` → NVMe.**
* OS: Windows 11 Home 10.0.26300, laptop on AC power, normal desktop background load
  (not an isolated benchmark host)
* Toolchain: go1.27.4 windows/amd64, modernc.org/sqlite v1.62.0 (pure Go, no cgo),
  pgregory.net/rapid v1.3.0, staticcheck 2026.2.2

---

## E1 — Static checks and test suites at M1 · measured

* Date: 2026-11-17 · Commit: `3ea2950` (clean tree)
* Commands, each run on its own; full output pasted:

```
$ gofmt -l .                       (no output)  exit=0
$ go vet ./...                     (no output)  exit=0
$ staticcheck ./...                (no output)  exit=0
$ go test -count=1 ./internal/... ./sdk/...
?   	tenacity/internal/clock	[no test files]
ok  	tenacity/internal/server	1.992s
ok  	tenacity/internal/store	1.549s
?   	tenacity/sdk/activity	[no test files]
?   	tenacity/sdk/client	[no test files]
?   	tenacity/sdk/worker	[no test files]
ok  	tenacity/sdk/workflow	0.782s
exit=0
$ go test -count=1 ./test/integration/...
ok  	tenacity/test/integration	2.488s
exit=0
$ go test -race ./sdk/workflow/
go: -race requires cgo; enable cgo by setting CGO_ENABLED=1
```

* Limitations: **the race detector has not been run** (no C toolchain on this machine). The
  dispatcher hands off between goroutines over unbuffered channels, which gives
  happens-before ordering, but that is an argument, not a race-detector result. To do: run
  `go test -race ./...` in a Linux container or CI.
* `sdk/activity`, `sdk/client` and `sdk/worker` have no unit tests of their own; the
  integration suite exercises them over HTTP.

## E2 — Property-based replay test under random faults · measured

* Date: 2026-11-17 · Commit: tree identical to `3ea2950` (run on the working tree
  immediately before that commit; the only later change was deleting rapid's
  `testdata/` failure file).
* Command:
  `go test -count=1 ./test/property/ -run TestPropReplayUnderFaults -v -rapid.checks=2000 -rapid.seed=20261117`
* What one case does: generates a random program (1–6 steps, each a single activity, a
  2–3-way parallel fan-out, or a 2–3-way *race* whose outcome depends on result arrival
  order). Runs it on the **real** server + SQLite store + replay engine with a fake clock,
  for up to 150 random actions: process a workflow task / crash holding it; complete an
  activity, fail it (retryable or not), or crash holding it; late completion from a
  "crashed" worker; jump the clock 0–40s and reap expired leases. Then drains fault-free
  and checks I1, I2, I3, I7, I4 on every committed prefix, plus a negative check that
  corrupting a random `ActivityScheduled` input raises `NonDeterminismError`.
* Raw result:

```
=== RUN   TestPropReplayUnderFaults
    replay_prop_test.go:311: [rapid] OK, passed 2000 tests (1m9.4211304s)
    replay_prop_test.go:384: fault coverage: {wfTasks:12977 wfCrashes:900 actCompletes:10829 actFails:957 actNonRetry:589 actCrashes:966 lateAccepted:527 lateRejected:188 advances:16010}
--- PASS: TestPropReplayUnderFaults (69.84s)
PASS
ok  	tenacity/test/property	70.069s
```

* Earlier run, same seed, at `279d9ae` (before the fix): **failed after 178 cases** with an
  I7 liveness failure. Root cause: a bug in the *test's* workflow code, not the engine. When
  both race branches failed permanently, nobody set the race future, so the workflow waited
  forever; the engine had already delivered both results and had no pending work. Fixed in
  `3ea2950`, and the I7 boundary is now documented in DESIGN.md.
* Does the test have teeth? Mutation check (not committed): replacing the fencing check in
  `leasedTask` with `if false` made this test fail after 70 cases with the default
  100-case budget. A separate mutation (delivering all results before running each recorded
  workflow task, i.e. ignoring `seen_event_id`) made
  `TestReplayRespectsWorkflowTaskBatches` fail.
* Limitations: single process, fake clock, no real process kills (M2 does those), one
  worker identity, one workflow per case. "Crash" means a worker abandons its lease; it
  does not mean the server crashed mid-transaction.

## E3 — Server hard-kill durability demo · measured (n=1, demo, not a statistic)

* Date: 2026-11-17 · Commit: `0f635df` · binary built with `go build -o bin/tenacity.exe ./cmd/tenacity`
* Procedure: server (`-workflow-task-timeout 2s`, `synchronous=FULL`, DB on the scratchpad
  under C: (NVMe)) + one worker as separate processes. Started
  `Flaky {"fail_times":4}`, waited 0.4s (history had 3 failed attempts), then
  `taskkill /F` on the server (TerminateProcess, the Windows analogue of `kill -9`) and
  `kill -9` on the worker. Restarted both on the same DB file.
* Raw result (after restart):

```
  "status": "COMPLETED",
  "result": "succeeded on attempt 5",
1 WorkflowStarted type=Flaky input={"fail_times":4}
2 WorkflowTaskCompleted seen=1 worker=LAPTOP-917M4TD3:8100
3 ActivityScheduled seq=1 name=FlakyOp
4 ActivityAttemptFailed seq=1 attempt=1
5 ActivityAttemptFailed seq=1 attempt=2
6 ActivityAttemptFailed seq=1 attempt=3
7 ActivityAttemptFailed seq=1 attempt=4
8 ActivityCompleted seq=1 attempt=5
9 WorkflowTaskCompleted seen=8 worker=LAPTOP-917M4TD3:19460
10 WorkflowCompleted result="succeeded on
```
  (last line truncated by `awk` field selection in the demo script, not by the system)
* Limitations: one run; the kill time was not randomised relative to commits; no
  power-loss test (`synchronous=FULL` is configured and verified by
  `TestPragmasApplied`, but fsync durability on power loss was not tested). M2 replaces
  this with a randomised harness.

## E4 — Micro-benchmarks · measured (internal baselines, NOT resume numbers)

* Date: 2026-11-17 · Commit: `3ea2950` · hardware above, DB on NVMe via `b.TempDir()`
* Command: `go test -run '^$' -bench . -benchmem -count=5 ./sdk/workflow/ ./internal/server/`
* Config: serial (one goroutine), in-process (no HTTP), WAL mode, single SQLite connection.
* Raw output:

```
goos: windows
goarch: amd64
pkg: tenacity/sdk/workflow
cpu: Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz
BenchmarkReplay/activities=10-8         	   16426	     75205 ns/op	        31.00 events	   24930 B/op	     156 allocs/op
BenchmarkReplay/activities=10-8         	   16280	     69867 ns/op	        31.00 events	   24931 B/op	     156 allocs/op
BenchmarkReplay/activities=10-8         	   17599	     61585 ns/op	        31.00 events	   24931 B/op	     156 allocs/op
BenchmarkReplay/activities=10-8         	   20040	     56933 ns/op	        31.00 events	   24931 B/op	     156 allocs/op
BenchmarkReplay/activities=10-8         	   17198	     67806 ns/op	        31.00 events	   24930 B/op	     156 allocs/op
BenchmarkReplay/activities=100-8        	    2121	    545607 ns/op	       301.0 events	  212630 B/op	    1333 allocs/op
BenchmarkReplay/activities=100-8        	    2048	    524548 ns/op	       301.0 events	  212621 B/op	    1333 allocs/op
BenchmarkReplay/activities=100-8        	    2424	    542694 ns/op	       301.0 events	  212606 B/op	    1333 allocs/op
BenchmarkReplay/activities=100-8        	    2518	    535161 ns/op	       301.0 events	  212611 B/op	    1333 allocs/op
BenchmarkReplay/activities=100-8        	    2076	    664476 ns/op	       301.0 events	  212602 B/op	    1333 allocs/op
BenchmarkReplay/activities=1000-8       	     238	   5202474 ns/op	      3001 events	 2399793 B/op	   13797 allocs/op
BenchmarkReplay/activities=1000-8       	     253	   5200513 ns/op	      3001 events	 2399803 B/op	   13797 allocs/op
BenchmarkReplay/activities=1000-8       	     243	   5078834 ns/op	      3001 events	 2399942 B/op	   13797 allocs/op
BenchmarkReplay/activities=1000-8       	     219	   4935537 ns/op	      3001 events	 2399673 B/op	   13796 allocs/op
BenchmarkReplay/activities=1000-8       	     246	   4559775 ns/op	      3001 events	 2399803 B/op	   13797 allocs/op
PASS
ok  	tenacity/sdk/workflow	24.845s
goos: windows
goarch: amd64
pkg: tenacity/internal/server
cpu: Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz
BenchmarkStartWorkflow/synchronous=FULL-8         	     648	   2004437 ns/op	    6530 B/op	     128 allocs/op
BenchmarkStartWorkflow/synchronous=FULL-8         	     609	   1946821 ns/op	    6476 B/op	     127 allocs/op
BenchmarkStartWorkflow/synchronous=FULL-8         	     578	   1858868 ns/op	    6531 B/op	     127 allocs/op
BenchmarkStartWorkflow/synchronous=FULL-8         	     744	   1499038 ns/op	    6510 B/op	     128 allocs/op
BenchmarkStartWorkflow/synchronous=FULL-8         	     751	   1774038 ns/op	    6495 B/op	     128 allocs/op
BenchmarkStartWorkflow/synchronous=OFF-8          	    4304	    311587 ns/op	    6713 B/op	     132 allocs/op
BenchmarkStartWorkflow/synchronous=OFF-8          	    3883	    301059 ns/op	    6685 B/op	     132 allocs/op
BenchmarkStartWorkflow/synchronous=OFF-8          	    3418	    324241 ns/op	    6677 B/op	     132 allocs/op
BenchmarkStartWorkflow/synchronous=OFF-8          	    3912	    332193 ns/op	    6699 B/op	     132 allocs/op
BenchmarkStartWorkflow/synchronous=OFF-8          	    4311	    269162 ns/op	    6703 B/op	     132 allocs/op
BenchmarkOneActivityWorkflow/synchronous=FULL-8   	     100	  10300190 ns/op	   70216 B/op	    1525 allocs/op
BenchmarkOneActivityWorkflow/synchronous=FULL-8   	     100	  13347971 ns/op	   70083 B/op	    1525 allocs/op
BenchmarkOneActivityWorkflow/synchronous=FULL-8   	     100	  11217412 ns/op	   70458 B/op	    1527 allocs/op
BenchmarkOneActivityWorkflow/synchronous=FULL-8   	     100	  10521703 ns/op	   70359 B/op	    1527 allocs/op
BenchmarkOneActivityWorkflow/synchronous=FULL-8   	     100	  10497666 ns/op	   69979 B/op	    1524 allocs/op
BenchmarkOneActivityWorkflow/synchronous=OFF-8    	     622	   2419645 ns/op	   70186 B/op	    1541 allocs/op
BenchmarkOneActivityWorkflow/synchronous=OFF-8    	     531	   2567273 ns/op	   70238 B/op	    1540 allocs/op
BenchmarkOneActivityWorkflow/synchronous=OFF-8    	     494	   2265735 ns/op	   70280 B/op	    1539 allocs/op
BenchmarkOneActivityWorkflow/synchronous=OFF-8    	     486	   2326268 ns/op	   70291 B/op	    1540 allocs/op
BenchmarkOneActivityWorkflow/synchronous=OFF-8    	     466	   2395220 ns/op	   70315 B/op	    1539 allocs/op
PASS
ok  	tenacity/internal/server	32.109s
```

* Derived (medians of the 5 runs; my arithmetic from the lines above):

| Benchmark | median | range |
|---|---|---|
| Replay, 10 activities (31 events) | 67.8 µs | 56.9–75.2 µs |
| Replay, 100 activities (301 events) | 542.7 µs | 524.5–664.5 µs |
| Replay, 1000 activities (3001 events) | 5.08 ms | 4.56–5.20 ms |
| StartWorkflow, FULL | 1.86 ms | 1.50–2.00 ms |
| StartWorkflow, OFF | 312 µs | 269–332 µs |
| One-activity workflow (7 write txns), FULL | 10.5 ms | 10.3–13.3 ms |
| One-activity workflow (7 write txns), OFF | 2.40 ms | 2.27–2.57 ms |

* Reading: replay cost grows linearly, about 1.7 µs per event. Because each workflow task
  replays the whole history, total replay work for an n-step workflow is O(n²); a
  1000-step agent pays about 5 ms of CPU per step at the end. At FULL, fsync accounts for
  roughly 80% of StartWorkflow time on this disk.
* Limitations (why these are not resume numbers): serial and in-process, so they say nothing
  about throughput under concurrency or over HTTP; a laptop with desktop load; Windows fsync
  behaviour; the FULL one-activity benchmark only reached b.N=100 per run. These are
  baselines for the M6 comparison, not headline figures. The defined metrics (DESIGN §8)
  have **not been measured yet** (starts/sec with C concurrent clients, dispatch
  latency p50/p99, recovery time): **pending (M2/M6 harness)**.

---

## Resume-ready claims so far

Only claims fully backed by an entry above:

* "Designed and built a durable-execution engine in Go: append-only per-workflow event log
  on SQLite, deterministic replay of workflow code via a cooperative coroutine scheduler,
  fencing-token leases, and retries with exponential backoff." (code at `3ea2950`; E1)
* "Validated replay and lease logic with a property-based test (rapid) running 2,000 seeded
  random fault schedules against the real server: 900 workflow-worker crashes, 966 activity
  crashes and 715 late completions (188 fenced off), checking history invariants on every
  committed prefix. It caught a liveness bug in test code; mutation testing confirmed it
  catches broken fencing." (E2)

Not yet claimable: any throughput, latency, recovery-time or "zero duplicates under
kill -9" figure. Those come from M2/M6.
