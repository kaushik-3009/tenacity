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

# Milestone 2 — crash safety

Raw reports (full JSON, including every orphaned task) and console output are committed in
[`docs/evidence/m2/`](evidence/m2/). Each report embeds the commit its binary was built
from (`vcs.revision`), plus `vcs.modified: false`.

## E5 — Checks at M2 · measured

* Date: 2026-11-17 · Commit: `f86b029` (clean tree) · each command run on its own:

```
$ gofmt -l .            (no output) exit=0
$ go vet ./...          (no output) exit=0
$ staticcheck ./...     (no output) exit=0
$ go test -count=1 ./internal/... ./sdk/...
?   	tenacity/internal/chaosapp	[no test files]
?   	tenacity/internal/clock	[no test files]
ok  	tenacity/internal/effector	0.743s
ok  	tenacity/internal/server	1.417s
ok  	tenacity/internal/store	1.013s
ok  	tenacity/internal/verify	1.327s
?   	tenacity/sdk/activity	[no test files]
?   	tenacity/sdk/client	[no test files]
?   	tenacity/sdk/worker	[no test files]
ok  	tenacity/sdk/workflow	0.487s
exit=0
$ go test -count=1 ./test/integration/...
ok  	tenacity/test/integration	3.739s
exit=0
$ go test -count=1 ./test/property/ -run TestPropReplayUnderFaults -v -rapid.checks=2000 -rapid.seed=20261117
    replay_prop_test.go:311: [rapid] OK, passed 2000 tests (1m14.5095519s)
    replay_prop_test.go:384: fault coverage: {wfTasks:12977 wfCrashes:900 actCompletes:10829 actFails:957 actNonRetry:589 actCrashes:966 lateAccepted:527 lateRejected:188 advances:16010}
--- PASS: TestPropReplayUnderFaults (74.90s)
exit=0
$ go test -count=1 ./test/chaos/
ok  	tenacity/test/chaos	27.527s
exit=0
```
* The fault-coverage line is identical to E2 (M1): with a fixed seed and a fake clock, the
  property test is fully deterministic.
* Race detector: still **not run** (no cgo toolchain), same as E1.
* Mutation checks run during M2 (not committed): disabling the worker heartbeat loop made
  `TestAutomaticHeartbeatsKeepSlowActivityAlive` fail with `HeartbeatTimeout`; reverting
  the queue-position fix made `TestReapedWorkflowTaskKeepsQueuePosition` fail.

## E6 — Chaos runs: 500 agent workflows, real process kills · measured

* Date: 2026-11-17 · Commit: `f86b029` · Hardware: "LAPTOP-A" above. DB on the NVMe SSD
  (scratchpad under `%TEMP%`).
* Build + command (one per seed):
  ```
  go build -o bin/chaos.exe ./cmd/chaos
  ./bin/chaos.exe -workflows 500 -workers 4 -kill-every 1s -seed {1,2,3} -dir <dir> -timeout 10m
  ```
* Config (harness defaults, recorded in each report's `config`):
  * **Topology:** the server and the mock effector run in the harness process; 4 worker
    processes are kept alive and respawned after every death. Each worker has 2 workflow
    pollers and 8 activity pollers.
  * **Workload:** all 500 workflows start at t0 (a burst). Each `ChaosAgent` workflow runs a
    Plan activity (5–40 ms), then 2–4 parallel Tool activities (10–80 ms each), then
    `SendEmail` and `Charge` against the effector. Each effect is followed by a 0–30 ms
    sleep to widen the F3 window.
  * **Faults:** an external `Process.Kill` (TerminateProcess on Windows) of a random worker
    every U(0.5, 1.5) s. In-process crash hooks (`os.Exit(137)`) fire with probability 0.005
    before an activity, 0.01 after an activity but before reporting it (F3), and 0.005
    before completing a workflow task.
  * **Timeouts and retries:** heartbeat timeout 1 s, start-to-close 10 s, workflow-task
    lease 2 s, reaper interval 100 ms, retry 200 ms × 2ⁿ capped at 2 s with unlimited
    attempts.
  * **Storage and effector:** SQLite `synchronous=FULL`; the effector deduplicates by
    idempotency key.
* **What is checked:**
  * every workflow completed;
  * every logical effect (`<wf>/email`, `<wf>/charge`) applied exactly once (keyed by a
    logical ID the workflow chooses, independent of the engine's key);
  * the receipt recorded in each result equals the receipt the effector issued;
  * `verify.Check` (I1–I3, I7 at quiescence, I9, plus I4 by replaying every history);
  * every task a dead worker held was finished by another worker.
* Raw summaries (console output, verbatim):

```
### seed 1   (docs/evidence/m2/chaos-500-s1-fix.*)
duration            24.3s
workflows           started=500 completed=500 failed=0 lost=0
worker deaths       external_kills=20 self_crashes=64 map[after_activity:36 before_activity:19 before_wf_complete:9] (worker processes started=88)
side effects        dedup=true requests=1056 applied=1000 dedup_hits=56 expected=1000 duplicates=0 missing=0 receipt_mismatch=0
orphaned tasks      total=331 activity=249 workflow=82 unresolved=0
recovery (all)      n=331 p50=1630ms p90=2124ms p99=4023ms max=5416ms mean=1734ms
recovery (activity) n=249 p50=1411ms p90=1991ms p99=4023ms max=5416ms mean=1613ms
recovery (wf task)  n=82 p50=2046ms p90=2146ms p99=4059ms max=4059ms mean=2102ms
detect (activity)   n=249 p50=1011ms p90=1091ms p99=1251ms max=1251ms mean=1005ms
invariants          runs=500 events=9775 replayed=500 violations=0
RESULT              PASS

### seed 2   (docs/evidence/m2/chaos-500-s2.*)
duration            24.1s
workflows           started=500 completed=500 failed=0 lost=0
worker deaths       external_kills=21 self_crashes=53 map[after_activity:28 before_activity:11 before_wf_complete:14] (worker processes started=78)
side effects        dedup=true requests=1046 applied=1000 dedup_hits=46 expected=1000 duplicates=0 missing=0 receipt_mismatch=0
orphaned tasks      total=319 activity=243 workflow=76 unresolved=0
recovery (all)      n=319 p50=1764ms p90=2261ms p99=4145ms max=5699ms mean=1854ms
recovery (activity) n=243 p50=1565ms p90=2319ms p99=4177ms max=5699ms mean=1770ms
recovery (wf task)  n=76 p50=2046ms p90=2169ms p99=4145ms max=4145ms mean=2122ms
detect (activity)   n=243 p50=1012ms p90=1113ms p99=1225ms max=1225ms mean=1001ms
invariants          runs=500 events=9772 replayed=500 violations=0
RESULT              PASS

### seed 3   (docs/evidence/m2/chaos-500-s3.*)
duration            41.2s
workflows           started=500 completed=500 failed=0 lost=0
worker deaths       external_kills=34 self_crashes=69 map[after_activity:38 before_activity:20 before_wf_complete:11] (worker processes started=107)
side effects        dedup=true requests=1056 applied=1000 dedup_hits=56 expected=1000 duplicates=0 missing=0 receipt_mismatch=0
orphaned tasks      total=404 activity=302 workflow=102 unresolved=0
recovery (all)      n=404 p50=1941ms p90=2621ms p99=4892ms max=6585ms mean=2022ms
recovery (activity) n=302 p50=1684ms p90=2655ms p99=4892ms max=6373ms mean=1959ms
recovery (wf task)  n=102 p50=2074ms p90=2277ms p99=4366ms max=6585ms mean=2210ms
detect (activity)   n=302 p50=991ms p90=1094ms p99=1524ms max=1530ms mean=981ms
invariants          runs=500 events=9838 replayed=500 violations=0
RESULT              PASS
```

* Totals over the 3 runs (my sums of the lines above): 1,500/1,500 workflows completed;
  261 worker deaths (75 external kills, 186 crash hooks); 1,054 orphaned tasks, all
  finished by another worker; 3,000/3,000 logical side effects applied exactly once;
  158 effect requests deduplicated by key; 29,385 history events, all passing invariant
  and replay checks.
* F3 window on side effects specifically: worker logs show 16 / 8 / 14 `after_activity`
  crash-hook hits on `SendEmail`/`Charge`, where the effect had been applied and the result
  had not been reported (`grep -E "^CRASH point=after_activity" | grep -cE "activity=(SendEmail|Charge)"`
  over the worker logs). `dedup_hits` (56/46/56) is larger because external kills and
  lost HTTP responses also land in that window; I didn't break those down further.
* **Recovery time definition as implemented:** for each task a dead worker held,
  `t(ActivityCompleted/Failed for that seq, or next WorkflowTaskCompleted for that run) − t(kill)`.
  * `t(kill)` is the harness clock just before `Process.Kill`, or the time the harness
    observed the exit for crash hooks (a few ms late, which shortens the measured
    recovery).
  * Event times come from the server clock. Both clocks are the same process's wall clock.
  * "Detect" is the time until the server recorded the attempt's lease expiry.
  * Orphans are found by listing tasks leased by the dead worker right after its death and
    again 500 ms later.
* Limitations:
  * One laptop. The server and effector are **not** killed in these runs (server
    hard-kill: only the n=1 demo in E3); only workers die.
  * The effector is key-native and in-memory, i.e. ADR-0003 class 1. **"0 duplicates"
    holds for that class only.**
  * Workflows start in a burst, so recovery includes queueing behind the startup backlog.
  * Recovery numbers depend on the configured heartbeat timeout (1 s) and retry backoff
    (200 ms). They describe this configuration, not an intrinsic speed.
  * Seeds fix the kill schedule and crash-hook decisions, but OS scheduling makes runs
    non-reproducible event-for-event. Deterministic simulation is M4.
  * SQLite single writer.

## E6b — Negative control: effector ignores idempotency keys · measured

* Date: 2026-11-17 · Commit: `f86b029` · same config as E6, seed 1, plus `-no-dedup`
* Command: `./bin/chaos.exe -workflows 500 -workers 4 -kill-every 1s -seed 1 -no-dedup -dir <dir> -timeout 10m`
* Raw (`docs/evidence/m2/chaos-500-negctl.*`), exit status 1:

```
duration            24.6s
workflows           started=500 completed=500 failed=0 lost=0
worker deaths       external_kills=19 self_crashes=63 map[after_activity:32 before_activity:13 before_wf_complete:18] (worker processes started=86)
side effects        dedup=false requests=1050 applied=1050 dedup_hits=0 expected=1000 duplicates=47 missing=0 receipt_mismatch=0
invariants          runs=500 events=9781 replayed=500 violations=0
RESULT              FAIL
  - 47 logical side effects applied more than once
```
* Meaning: the same crashes that E6 survives with 0 duplicates produce 47 duplicate side
  effects when the effector doesn't honour the key. The harness can therefore detect
  duplicates, and the zero in E6 is a result, not a blind spot. A smaller version of this
  control runs in the test suite (`test/chaos`) on every `go test ./test/chaos/`.

## E7 — Workflow-task recovery tail: diagnosis and fix · measured

* Before the fix: commit `06537a1`, identical config and seed 1 (`chaos-500-s1.*`):
  ```
  recovery (all)      n=335 p50=1806ms p90=5731ms p99=8239ms max=10208ms mean=2684ms
  recovery (activity) n=250 p50=1427ms p90=2112ms p99=4551ms max=5396ms mean=1694ms
  recovery (wf task)  n=85 p50=5569ms p90=8175ms p99=10208ms max=10208ms mean=5598ms
  detect (activity)   n=250 p50=1014ms p90=1095ms p99=1262ms max=1287ms mean=1010ms
  ```
* Breakdown by kill time (computed from `orphan_details` in that report): median
  workflow-task recovery was 6.8 s / 8.1 s / 5.6 s / 4.5 s / 2.1 s for kills in the
  0–5 / 5–10 / 10–15 / 15–20 / 20–25 s windows, falling to the lease time as the startup
  backlog drained. Activity medians stayed between 1.2 and 1.8 s throughout.
* Control: same commit and seed, 100 workflows (`chaos-100-s1.report.json`):
  `recovery (wf task) n=8 p50=2011ms p90=2554ms max=2554ms`. So detection was fine and the
  extra time was queueing.
* Cause: the reaper released expired workflow tasks with `visible_at = now`, putting
  in-progress work behind every newer task. Fix in `f86b029`: keep the original
  `visible_at` (age order). Regression test `TestReapedWorkflowTaskKeepsQueuePosition`
  fails on `06537a1` and passes on `f86b029`.
* After the fix: same config and seed (E6 seed 1):

| wf-task recovery | p50 | p90 | p99 | max |
|---|---|---|---|---|
| before (`06537a1`) | 5,569 ms | 8,175 ms | 10,208 ms | 10,208 ms |
| after (`f86b029`) | 2,046 ms | 2,146 ms | 4,059 ms | 4,059 ms |

* Limitation: one before/after pair (n=1 run each, 85 vs 82 orphaned workflow tasks). Seeds
  2 and 3 after the fix show the same shape (p50 2,046 / 2,074 ms).

---

## Resume-ready claims so far

Only claims fully backed by an entry above:

* "Designed and built a durable-execution engine in Go: append-only per-workflow event log
  on SQLite, deterministic replay of workflow code via a cooperative coroutine scheduler,
  fencing-token leases, heartbeats, and retries with exponential backoff." (E1, E5)
* "Validated replay and lease logic with a property-based test (rapid) running 2,000 seeded
  random fault schedules against the real server: 900 workflow-worker crashes, 966 activity
  crashes and 715 late completions (188 fenced off), checking history invariants on every
  committed prefix. It caught a liveness bug in test code; mutation testing confirmed it
  catches broken fencing." (E2, E5)
* "Built a crash-test harness that force-kills worker processes and injects crashes between
  a side effect and its acknowledgement. Across 3 seeded runs of 500 agent workflows (261
  worker deaths, 1,054 orphaned tasks), all 1,500 workflows completed with 0 duplicate and
  0 missing side effects out of 3,000, verified against an external effect ledger; a
  negative control without idempotency produced 47 duplicates." (E6, E6b)
* "Diagnosed a recovery-time tail with a controlled experiment (queueing, not detection)
  and fixed task ordering, cutting workflow-task recovery p99 from 10.2 s to 4.1 s and p50
  from 5.6 s to 2.0 s in a 500-workflow crash test." (E7)
* "Median recovery after a worker kill: 1.6–1.9 s (p99 4.0–4.9 s) with a 1 s heartbeat
  timeout, on a single laptop." (E6; always quote with the heartbeat timeout and hardware.)

Not yet claimable: throughput (starts/sec), activity dispatch latency, behaviour under
server crashes at scale, multi-node anything. Those come from M3/M4/M6.
