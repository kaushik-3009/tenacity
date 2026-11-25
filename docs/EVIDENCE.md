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
  latency p50/p99, recovery time): **pending (M2/M6 harness)**. *Update: measured in
  E22 (M6).*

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

# Milestone 3 — sharding, matching, timers, signals

Raw outputs are in [`docs/evidence/m3/`](evidence/m3/).

**Build provenance note.** The chaos reports record `vcs.revision = ef6c6d3` and
`vcs.modified = true`. "Modified" comes from **untracked** files (benchmark outputs
already in `docs/evidence/m3/`; Go counts untracked files). `git diff --stat ef6c6d3`
was empty at build time and after the runs: no tracked file, and no code, differed.
Process fix for M4: build benchmark binaries before writing any output into the tree.

## E8 — Checks at M3 · measured

* Date: 2026-11-17 · Commit: `ef6c6d3` (clean tree) · each command run on its own:

```
$ gofmt -l .           (no output) exit=0
$ go vet ./...         (no output) exit=0
$ staticcheck ./...    (no output) exit=0
$ go test -count=1 ./internal/... ./sdk/...
?   	tenacity/internal/chaosapp	[no test files]
?   	tenacity/internal/clock	[no test files]
ok  	tenacity/internal/effector	1.124s
ok  	tenacity/internal/matching	0.590s
ok  	tenacity/internal/server	2.264s
ok  	tenacity/internal/store	1.597s
ok  	tenacity/internal/verify	1.817s
?   	tenacity/sdk/activity	[no test files]
?   	tenacity/sdk/client	[no test files]
?   	tenacity/sdk/worker	[no test files]
ok  	tenacity/sdk/workflow	0.662s
exit=0
$ go test -count=1 ./test/integration/...
ok  	tenacity/test/integration	7.095s
exit=0
$ go test -count=1 ./test/property/ -run TestPropReplayUnderFaults -v -rapid.checks=2000 -rapid.seed=20261117
    replay_prop_test.go:320: [rapid] OK, passed 2000 tests (1m6.0476448s)
    replay_prop_test.go:394: fault coverage: {wfTasks:11880 wfCrashes:846 actCompletes:8408 actFails:780 actNonRetry:439 actCrashes:759 lateAccepted:403 lateRejected:147 advances:14980 timersFired:1333}
--- PASS: TestPropReplayUnderFaults (66.51s)
exit=0
$ go test -count=1 ./test/chaos/
ok  	tenacity/test/chaos	41.731s
exit=0
```
* The property generator gained a durable-sleep step in M3, so its fault counts differ from
  E2/E5 (different programs for the same seed); 1,333 timers fired across the 2,000 cases.
* Race detector: still not run (no cgo).
* New tests that were first shown to fail on the buggy code (each was red before its fix):
  `TestDelayedAndDedupe` (matcher panic on a delayed-only queue),
  `TestFailedLeaseAttemptKeepsTaskDispatchable` (lost reference),
  `TestCompletionWithUnseenSignalIsRejected` (mutation: rule disabled → fails).

## E9 — Chaos v2: worker kills + server kills + timers + approval signals · measured

* Date: 2026-11-17 · Commit: `ef6c6d3` (see provenance note) · Hardware: LAPTOP-A
* Command (one per seed):
  ```
  go build -o bin/chaos.exe ./cmd/chaos
  ./bin/chaos.exe -workflows 500 -workers 4 -shards 4 -kill-every 1s -server-kill-every 5s \
      -sleep-max 2s -approval-timeout 60s -seed {1,2,3} -dir <dir> -out <report> -timeout 10m
  ```
* What's new vs E6:
  * **The server is a child process, hard-killed** (TerminateProcess) every U(2.5, 7.5) s and
    restarted on the same 4-shard data dir 300 ms later. The harness drives everything over
    HTTP with retries.
  * Each workflow sleeps up to 2 s on a **durable timer**, sends the email, then waits up to
    60 s for an **`approve` signal** (sent by the harness at U(0, 3) s after start), and only
    then charges.
  * Checks extended: the charge must be applied iff approved; timer lag, including timers
    whose `fire_at` fell inside an outage; server downtime; first commit after each restart.
* Raw summaries (verbatim; full JSON in `docs/evidence/m3/chaos-500-s{1,2,3}.*`):

```
### seed 1
duration            16.6s
workflows           started=500 completed=500 failed=0 lost=0 approved=500 approval_timed_out=0
worker deaths       external_kills=12 self_crashes=57 map[after_activity:24 before_activity:17 before_wf_complete:16] (worker processes started=73)
server kills        2
signals             sent=500 not_running=0 failed=0
side effects        dedup=true requests=1051 applied=1000 dedup_hits=51 expected=1000 duplicates=0 missing=0 unexpected=0 receipt_mismatch=0
orphaned tasks      total=291 activity=207 workflow=84 unresolved=0
recovery (all)      n=291 p50=1493ms p90=2151ms p99=3597ms max=4233ms mean=1659ms
server downtime     n=2 p50=387ms p90=404ms p99=404ms max=404ms mean=395ms
server resume       n=2 p50=4ms p90=63ms p99=63ms max=63ms mean=33ms
timer lag           n=500 p50=1ms p90=45ms p99=331ms max=387ms mean=19ms
timer lag (outage)  n=20 p50=102ms p90=333ms p99=370ms max=370ms mean=179ms
backlog             activity p50=0 p90=44 max=124 | workflow p50=337 p90=401 max=408  (ready tasks, sampled every 200ms)
invariants          shards=4 runs=500 events=11964 replayed=500 violations=0
RESULT              PASS
### seed 2
duration            42.7s
workflows           started=500 completed=500 failed=0 lost=0 approved=500 approval_timed_out=0
worker deaths       external_kills=31 self_crashes=54 map[after_activity:21 before_activity:18 before_wf_complete:16] (worker processes started=89)
server kills        8
signals             sent=500 not_running=0 failed=0
side effects        dedup=true requests=1056 applied=1000 dedup_hits=56 expected=1000 duplicates=0 missing=0 unexpected=0 receipt_mismatch=0
orphaned tasks      total=333 activity=251 workflow=82 unresolved=0
recovery (all)      n=333 p50=2253ms p90=5801ms p99=10166ms max=12203ms mean=3258ms
server downtime     n=8 p50=407ms p90=430ms p99=430ms max=430ms mean=411ms
server resume       n=8 p50=48ms p90=318ms p99=318ms max=318ms mean=109ms
timer lag           n=500 p50=12ms p90=247ms p99=479ms max=755ms mean=74ms
timer lag (outage)  n=22 p50=168ms p90=327ms p99=393ms max=393ms mean=199ms
backlog             activity p50=0 p90=179 max=396 | workflow p50=434 p90=457 max=471  (ready tasks, sampled every 200ms)
invariants          shards=4 runs=500 events=11876 replayed=500 violations=0
RESULT              PASS
### seed 3
duration            44.4s
workflows           started=500 completed=500 failed=0 lost=0 approved=500 approval_timed_out=0
worker deaths       external_kills=33 self_crashes=68 map[after_activity:38 before_activity:16 before_wf_complete:14] (worker processes started=105)
server kills        7
signals             sent=500 not_running=0 failed=0
side effects        dedup=true requests=1047 applied=1000 dedup_hits=47 expected=1000 duplicates=0 missing=0 unexpected=0 receipt_mismatch=0
orphaned tasks      total=382 activity=269 workflow=113 unresolved=0
recovery (all)      n=382 p50=2014ms p90=3057ms p99=6235ms max=7663ms mean=2113ms
server downtime     n=7 p50=413ms p90=423ms p99=423ms max=423ms mean=409ms
server resume       n=7 p50=30ms p90=387ms p99=387ms max=387ms mean=87ms
timer lag           n=500 p50=17ms p90=150ms p99=546ms max=722ms mean=54ms
timer lag (outage)  n=44 p50=143ms p90=329ms p99=378ms max=378ms mean=159ms
backlog             activity p50=0 p90=84 max=115 | workflow p50=450 p90=470 max=486  (ready tasks, sampled every 200ms)
invariants          shards=4 runs=500 events=11865 replayed=500 violations=0
RESULT              PASS
```

* Totals over the 3 runs (my sums of the lines above): 1,500/1,500 workflows completed;
  **17 server hard-kills**; 255 worker deaths (76 external, 179 crash hooks); 1,006 orphaned
  tasks, all finished by another worker; 1,500/1,500 approval signals delivered;
  3,000/3,000 logical effects applied exactly once and 0 unauthorised charges; 154 retried
  effect requests deduplicated by key; 1,500 durable timers fired (86 of them due during a
  server outage); 35,705 events passing invariant and replay checks.
* **Recovery tail is outage-driven** (split computed from `orphan_details` and
  `server_kill_details` in the reports; "overlapping" = the window from worker death to
  recovery intersects a server kill→ready window):

| seed | recoveries not overlapping an outage | recoveries overlapping one |
|---|---|---|
| 1 | n=219, p50 1.40 s, p99 2.93 s, max 3.60 s | n=72, p50 1.70 s, p99 4.23 s |
| 2 | n=142, p50 1.80 s, p99 2.91 s, max 3.61 s | n=191, p50 3.95 s, p99 11.06 s |
| 3 | n=258, p50 1.72 s, p99 4.34 s, max 4.57 s | n=124, p50 2.50 s, p99 7.35 s |

  Without an outage, recovery matches M2 (E6). How the extra time divides (lease expiry
  after restart, completions lost with the dying server, backlog) was **not measured**.
* Timers due during an outage fired 0.1–0.4 s late, i.e. right after the restart; none was
  lost or fired twice (I3 for timers holds in `verify`).
* Limitations: one laptop; the effector never crashes; signals are at-least-once under
  client retry (ADR-0010; harmless here because the workflow reads one); workflows start in
  a burst, so the workflow-task backlog stays at about 340–490 ready tasks for most of each
  run; seeds fix kill schedules but runs aren't event-for-event reproducible.

## E9b — Negative control under the M3 configuration · measured

* Commit `ef6c6d3`; same command as E9, seed 1, plus `-no-dedup`. Exit status 1.

```
duration            17.5s
workflows           started=500 completed=500 failed=0 lost=0 approved=500 approval_timed_out=0
worker deaths       external_kills=13 self_crashes=59 map[after_activity:39 before_activity:12 before_wf_complete:8] (worker processes started=76)
server kills        2
side effects        dedup=false requests=1061 applied=1061 dedup_hits=0 expected=1000 duplicates=56 missing=0 unexpected=0 receipt_mismatch=0
invariants          shards=4 runs=500 events=11946 replayed=500 violations=0
RESULT              FAIL
  - 56 logical side effects applied more than once
```

## E10 — 1M pending timers · measured

* Date: 2026-11-17 · Binary built from the tree committed as `455b6f0` (timer code
  unchanged since; later commits touched signals and the harness only). One shard,
  `synchronous=FULL`, NVMe.
* Command: `./bin/timerbench.exe -pending {0|1000000} -due 20000 -window 10s -seed {1,2,3}`
  run interleaved 0/1M three times, plus `-window 1s` (capacity) once each.
* Setup: the 1M pending timers (due 1 h–24 h out, spread over 1,000 runs) are **bulk-inserted
  directly into the timer table**, not created via workflows (that would take about 30 min at
  our start rate). The 20,000 due timers (one run each) are fired by the **production timer
  loop** (`server.RunTimers`): TimerFired + workflow task + row delete per timer, 256 per
  transaction.
* Raw (lines from `docs/evidence/m3/timerbench-*.txt`):

```
p0 r1   fired 20000 timers over 10.0s (1996/s; offered rate 2000/s)  lag ms: min=0.0 p50=7.6 p90=28.9 p99=61.9 max=93.3
p1M r1  fired 20000 timers over 10.0s (1995/s; offered rate 2000/s)  lag ms: min=0.0 p50=46.8 p90=121.6 p99=177.5 max=201.5
p0 r2   fired 20000 timers over 10.0s (1996/s; offered rate 2000/s)  lag ms: min=0.0 p50=21.2 p90=68.8 p99=107.4 max=158.1
p1M r2  fired 20000 timers over 10.4s (1930/s; offered rate 2000/s)  lag ms: min=0.0 p50=81.6 p90=193.5 p99=316.0 max=365.0
p0 r3   fired 20000 timers over 10.3s (1938/s; offered rate 2000/s)  lag ms: min=0.0 p50=183.7 p90=387.4 p99=468.3 max=497.2
p1M r3  fired 20000 timers over 10.0s (2000/s; offered rate 2000/s)  lag ms: min=0.0 p50=7.7 p90=26.6 p99=44.9 max=63.7
capacity p0   fired 20000 timers over 6.3s (3194/s; offered rate 20000/s)
capacity p1M  fired 20000 timers over 5.7s (3486/s; offered rate 20000/s)
heap after firing: 2.6–2.7 MB in every saved run, with or without 1M pending
1M pending load (setup, bulk insert): 54.1–91.4 s (10.9k–18.5k rows/s); DB 81 MB vs 12 MB
```
* Reading:
  * Firing **kept up with the offered 2,000/s in all runs** (1,930–2,000/s), with or without
    1M pending.
  * Saturated capacity was 3.2k/s (0 pending) and 3.5k/s (1M pending); one run each.
  * Pending timers cost no heap.
  * Lag at about 60% utilization varies 24× between identical runs, which swamps any
    difference between 0 and 1M pending. **No lag number is claimed.**
* The first version of this benchmark said the opposite (1M pending: lag p50 2.0 s, 1,354/s).
  A CPU profile showed 45% of time in the benchmark's own `COUNT(*)` progress polling, which
  scanned 1M rows on the shard's single connection and starved the timer loop. Fixed by
  polling an indexed `MIN(fire_at)`. The discarded runs are not counted above.

## E11 — Cross-tenant fairness (FIFO vs weighted round-robin) · measured

* Date: 2026-11-17 · Commit `ef6c6d3` · `./bin/fairbench.exe -noisy 2000 -quiet 50`
  (reps 1–3: FIFO then fair; rep 4: `-modes fair,fifo`, order reversed)
* Setup: in-process server (4 shards, FULL) + one in-process worker with 4 workflow and 4
  activity pollers (deliberately limited); each workflow = 1 activity sleeping 20 ms. The
  noisy tenant starts 2,000 workflows at t0; the quiet tenant starts 50 at t0+0.5 s.
  Latency = WorkflowCompleted − WorkflowStarted commit.
* Raw (quiet tenant p50 / p99, and throughput; full output in `fairbench-r*.txt`):

| rep (order) | FIFO quiet p50 / p99 | fair quiet p50 / p99 | FIFO wf/s | fair wf/s |
|---|---|---|---|---|
| 1 (fifo→fair) | 14,037 / 14,075 ms | 323 / 555 ms | 117 | 68 |
| 2 (fifo→fair) | 35,263 / 35,771 ms | 827 / 958 ms | 47 | 51 |
| 3 (fifo→fair) | 32,247 / 32,820 ms | 1,032 / 1,107 ms | 51 | 50 |
| 4 (fair→fifo) | 23,821 / 23,924 ms | 322 / 526 ms | 74 | 115 |

* Reading:
  * Fair dispatch cut the quiet tenant's p50 by **31–74×** in every pair.
  * Throughput favoured whichever mode ran first (rep 1: FIFO first, FIFO faster; rep 4:
    fair first, fair faster). The absolute rate also drifted from 117 to 47 wf/s over the
    session, which looks like laptop thermal/power state. **No throughput cost of fairness is
    detectable**, and none is claimed in either direction.
  * The noisy tenant's latency is set by its own backlog in both modes.
* Limitations: one machine, in-process (no HTTP), two tenants, equal weights, unit-cost tasks.

---

## E12 — Raft liveness bug found by the simulator (seed 74) · measured

* Date: 2026-11-17 · SHA: 8afb332 · Windows 11, 8 logical CPUs, go1.27.4
* Command: `go test ./internal/raftsim -run 'TestRegressionSeed74|TestSimIsDeterministic' -v -count=1`
* Raw: `docs/evidence/m4/seed74-regression.txt` (PASS, converged 11 steps after healing)
* What happened: `DefaultConfig(74)` reported a Liveness violation (no leader after
  healing). Cause: a stale-log node with a fast clock sent higher-term vote requests; the
  up-to-date followers rejected the vote but still reset their election timers, so none
  of them ever campaigned. Fix: adopt the term without resetting the timer unless the vote
  is granted (Raft Figure 2). The regression test fails before the fix and passes after.
* Limitations: one seed, one bug; liveness is checked only within a bounded heal window
  (`HealSteps`).

## E13 — Mutation testing of the Raft simulator (swarm mode) · measured

* Date: 2026-11-17 · SHA: 8afb332 (mutations applied to a temporary copy, file restored,
  verified with `git diff --stat`) · Windows 11, 8 logical CPUs, go1.27.4
* Command: `PARALLEL=2 bash scripts/mutate-raft.sh 1000` (1,000 `SwarmConfig` seeds per mutation)
* Raw: `docs/evidence/m4/mutation-swarm-1000.txt`

| planted bug | seeds that fail (of 1,000) | first violation kind |
|---|---|---|
| leader commits old-term entries by counting (Figure 8) | 7 | LeaderCompleteness |
| vote ignores "candidate log up to date" | 903 | LeaderCompleteness |
| follower commits past last new entry | 39 | StateMachineSafety |
| vote not persisted before reply | 4 | ElectionSafety (+ LogMatching) |
| truncate log on every append | 893 | Panic / LeaderCompleteness / Liveness |

* Result: **5 of 5 caught.** The real code (same SHA, same runner) reported 0 violations
  on 2,000 swarm seeds earlier the same day
  (console output only, not saved; superseded by E15, 10,000 seeds with raw output).
* Context: the first round, using one fixed fault profile (`DefaultConfig`, 2,000 seeds),
  caught 1 of 5. Swarm configs, leader-targeted crashes and recording panics as violations
  were added in response.
* Limitations: two bugs are rare-hit (Figure 8: 0.7% of seeds; unpersisted vote: 0.4%),
  so runs of fewer than ~1,000 seeds may miss them. Five mutations are a sample of
  known Raft bugs, not proof of correctness.

## E14 — Replicated metadata KV: linearizability and exactly-once under retries · measured

* Date: 2026-11-17 · SHA: de369cf (clean tree) · Windows 11, 8 logical CPUs, go1.27.4
* Commands (`bin/raftsim.exe` built from that SHA; 2 parallel simulations, below-normal priority):
  * `raftsim -kv -seeds 10000` → raw `docs/evidence/m4/kv-swarm-10000.txt` / `.json`
  * `raftsim -kv -seeds 1000 -kv-no-dedup` and `raftsim -kv -seeds 1000 -kv-local-reads -v`
    → raw `docs/evidence/m4/kv-negative-controls-1000.txt`
  * checks and tests at the same change: `checks-kv.txt`, `tests-kv.txt`
* Setup: per-seed swarm profile (3 or 5 nodes, loss up to 30%, duplication up to 10%, crashes,
  leader crashes, partitions, clock skew) plus 2–6 clients doing get/put/append/cas on 1–4
  keys, with timeouts, retries at random nodes and leader redirects. All operations go
  through the Raft log; each client history is checked with `internal/linz`.

| run | seeds | client ops | retries | retried requests deduplicated | violations |
|---|---|---|---|---|---|
| real KV | 10,000 | 456,704 | 2,320,728 | 116,267 | **0** |
| control: no dedup | 1,000 | 48,288 | 234,496 | 0 (disabled) | 789 seeds (Linearizability) |
| control: leader-local reads | 1,000 | 52,212 | 227,603 | 7,964 | 5 seeds (Linearizability) |

* Faults in the 10k run: 395,870 crashes, 200,604 partitions, 18.6M dropped and 3.7M
  duplicated Raft messages. After healing, every pending request completed within 306
  steps (p50 59, p99 148). Largest per-key history checked: 238 operations. Wall time 112 s.
* Limitations: the stale-read control is caught on only 0.5% of seeds (ADR-0012), so
  "0 violations" says much more about duplicates than about stale reads. Simulated clients
  and network, not a deployed cluster. The runner's banner prints `nodes=5 steps=2000`
  (flag defaults) even in swarm mode, where each seed has its own profile.

## E15 — Raft core on 10,000 swarm seeds · measured

* Date: 2026-11-17 · SHA: de369cf (clean tree) · same machine and settings as E14
* Command: `raftsim -seeds 10000` → raw `docs/evidence/m4/raft-swarm-10000.txt` / `.json`
* Result: **0 violations** of Election Safety, Leader Append-Only, Log Matching, Leader
  Completeness, State Machine Safety or liveness. 391,293 crashes, 382,509 restarts,
  200,781 partitions, 201,850 elections, 69M dropped and 58M duplicated messages,
  3.66M committed entries. Heal steps to converge: p50 33, p99 550, max 2,968. Wall time
  1,636 s at 2 parallel simulations.
* Limitations: the slowest seed converged at 2,968 of the 3,000 allowed heal steps, so the
  liveness bound is close to tight for the worst profiles (no PreVote; batch size 1 makes
  catch-up slow). This is a ticks-based model, not a performance measurement.

## E16 — Shard ownership with fencing epochs · measured

* Date: 2026-11-17 · Windows 11, 8 logical CPUs, go1.27.4 · `bin/raftsim.exe` at 2 parallel
  simulations, below-normal priority
* Store fencing (real SQLite, two handles on one file), SHA 74a6c96:
  * `go test -count=1 -v ./internal/store -run 'Fenc|Acquire|Deposed|Unfenced'` → 4/4 pass
    (raw `docs/evidence/m4/checks-ownership.txt`, with vet, staticcheck, build and all tests)
  * Mutant with the in-transaction epoch check removed → both fencing tests fail: the
    deposed owner's write succeeds, and it commits task 13 after the new owner's task 12
    (raw `docs/evidence/m4/store-fencing-mutation.txt`; file restored, 0-line diff)
* Protocol, simulated, SHA a481c1b (clean tree):
  `raftsim -own -seeds 10000` → raw `docs/evidence/m4/own-swarm-10000.txt` / `.json`

| run | seeds | claims won | takeovers attempted | writes accepted | writes fenced | violations |
|---|---|---|---|---|---|---|
| real protocol | 10,000 | 73,117 | 41,723 | 6,076,131 | 1,076,014 | **0** |
| control: no fencing | 1,000 | 7,587 | 4,432 | 733,634 | (off) | 608 seeds: StaleWriteAccepted |
| control: claims by put, not CAS | 1,000 | 10,438 | 4,483 | 855,814 | 98,101 | 859 seeds: EpochClaimedTwice, WriteByNonOwner (+271 Liveness) |

* The 10k run also had 245,192 member pauses with 174,870 writes landing after the pause,
  396,447 Raft node crashes, 200,832 partitions, and 627,395 KV operations (linearizable;
  123,156 retried requests deduplicated). Every seed converged after healing (every shard
  owned, acquired and written): p50 82 steps, p99 266, max 1,068.
* Controls: raw `docs/evidence/m4/own-negative-controls-1000.txt`, run at SHA 74a6c96 (the
  checker fix in E17 does not touch the ownership checks).
* Limitations: shard storage is modelled as shared and reliable (delayed, never lost);
  takeovers are random rather than driven by a failure detector; the server does not use
  ownership yet; the cost of the per-transaction epoch check is not measured.

## E17 — Simulator false positive found and fixed (Leader Completeness) · measured

* Date: 2026-11-17. First 10k ownership run (SHA 74a6c96): 1 failed seed of 10,000,
  `seed=9736 LeaderCompleteness: leader 1 (term 24) has a different entry at committed
  index 8` (raw `docs/evidence/m4/own-swarm-10000-v1-checker-false-positive.txt`).
* Diagnosis from a trace (`raftsim.DebugTrace`): n2 became leader of term 25 at t=592 and
  committed index 8; n1 became leader of term 24 at t=594 on a delayed vote reply. Raft's
  property covers only entries committed in *earlier* terms, so this is legal; the
  checker compared new leaders against every committed entry.
* Fix (SHA a481c1b): track the term each index was committed in (lowest term of any node
  applying it, never below the real commit term) and check only earlier-term entries.
  Regression test `TestRegressionSeed9736StaleTermLeaderIsNotAViolation`.
* Did the fix weaken the checker? Raft mutation suite rerun (raw
  `docs/evidence/m4/mutation-swarm-1000-v2.txt`): the same 5/5 planted bugs caught on the
  same seeds and seed counts (7, 903, 39, 4, 893).
* E14 and E15 were run with the stricter (false-positive-prone) checker and found 0
  violations, so their results stand.

## E18 — Cluster mode: real node processes killed · measured

* Date: 2026-11-17 · Windows 11, 8 logical CPUs, go1.27.4 · everything on one laptop (3
  node processes + 4 worker processes + the harness)
* Final runs at SHA 261bb74 (clean tree), `bin/chaos` built from it, one run at a time:
  `chaos -cluster-nodes 3 -shards 4 -workers 4 -kill-every 1s -server-kill-every 3s
  -server-down 2s -dead-after 1s -sleep-max 20s -approval-timeout 30s -signal-delay-max 20s
  -workflows 1000 -seed {1,2,3}` → raw `docs/evidence/m4/cluster-chaos-1000-seed{1,2,3}.txt` / `.json`.
  Each node kill is a `TerminateProcess` of one random node (one node down at a time); the
  node restarts on the same port and data after 2 s.
* Checks at the same SHA (fmt, vet, staticcheck, build, all tests, `TestClusterFailover`
  10/10, full `test/chaos`): raw `docs/evidence/m4/checks-cluster.txt`

| seed | workflows completed | node kills | worker deaths | effects applied | duplicates / missing | signals failed | invariant violations | result |
|---|---|---|---|---|---|---|---|---|
| 1 | 1000/1000 | 18 | 183 | 1,999 | 0 / 0 | 0 | 0 | PASS |
| 2 | 1000/1000 | 23 | 194 | 1,989 | 0 / 0 | 0 | 0 | PASS |
| 3 | 1000/1000 | 23 | 193 | 1,990 | 0 / 0 | 0 | 0 | PASS |
| control `-no-dedup` (300 wf, seed 7) | 300/300 | 8 | 70 | 624 | **23** / 0 | 0 | 0 | FAIL (expected) |

Time from killing a node that served shards until every shard was served again (each
shard by exactly one live node, polled every 20 ms via `GET /v1/admin/ownership`), with a
1 s failure-detection timeout:

| seed | n (kills of shard-holding nodes) | p50 | p90 | max |
|---|---|---|---|---|
| 1 | 12 | 1,351 ms | 1,479 ms | 1,531 ms |
| 2 | 14 | 1,472 ms | 1,674 ms | 2,201 ms |
| 3 | 17 | 1,544 ms | 2,152 ms | 2,272 ms |

Recovery of tasks held by dead workers (kill → task finished by someone else), all task
kinds: p50 2.07 / 2.15 / 2.20 s, p99 7.5 / 7.4 / 9.0 s, max 11.1 / 11.7 / 31.0 s (seeds
1/2/3; heartbeat timeout 1 s, workflow-task lease 2 s).

**Found on the way (all fixed before the final runs):**
* *Startup race (real bug).* `TestClusterFailover` failed 1 of 5 with `apply schema:
  database is locked`: nodes starting together opened the same new shard file, and
  auto-commit DDL / the first WAL switch can return SQLITE_BUSY without honouring
  `busy_timeout`. Fix: schema + migration in one `BEGIN IMMEDIATE` transaction, retried on
  BUSY (SHA 00d89d0). `TestConcurrentOpenOfNewFile` fails on the old code. Afterwards
  20/20 then 10/10 runs pass.
* *Dropped client requests (real bug).* v1 runs (SHA 99c3084, raw
  `docs/evidence/m4/e18-v1/`) had 1–3 undelivered approval signals per 1,000-workflow run
  (otherwise 0 lost, 0 duplicates). Cause: a node forwards on its own ownership view; when
  the shard had moved again, the stale owner's `421 not_owner` was passed to the client,
  which treats it as final. Fix: a forward answered with 421 becomes `503 unavailable`,
  which clients retry (SHA 363265e; `TestClusterHandlerStaleOwnerIsUnavailable` fails on
  the old code). v2: 0 failed signals in 3 runs.
* *Harness false alarms.* A worker that committed its own result a few ms before dying
  (event stamped before the harness observed the death, commit visible after its lease
  sweep) was counted as an unresolved orphan (once in a 300-workflow run, once in the v1
  control). Histories show the attempt ran once and was never retried. Such leases are now
  reported as `finished_by_holder` (0–2 per run) instead of being dropped silently.

**Limitations:**
* One machine; all nodes share the shard files (ADR-0014). No rebalancing after a node
  returns. "server downtime" in these reports is the node restart time (2 s pause plus
  1–2 s startup), not service downtime; the shard table above is the client-visible gap.
* The 31 s maximum task recovery in seed 3 (a workflow task of `agent-00811` on shard 1,
  during a window with 7 node kills in 35 s) is not root-caused. p99 stayed at 9.0 s.
* Approval signals that arrived after the workflow had given up (`not_running`, 10–11 per
  run) are expected behaviour, not failures.
* The epoch check's cost per write is still unmeasured; no throughput numbers here.
* The metadata Raft log has no snapshots or compaction: every ownership round appends
  1 + (other nodes) + shards entries per node (reads go through the log), about 14/s per node at
  the 500 ms default (70/s at the 100 ms used here). Fine for these runs; not for a
  long-lived cluster. (Reduced to 1 entry per round in E19.)

## E19 — CPU and memory; idle cost of the metadata group cut · measured

* Date: 2026-11-18 · LAPTOP-A (above), normal desktop load, one run at a time.
* **Before:** `bin/` built from `70b2c62` (= tag v0.4.0 content). **After:** built from the
  tree committed as `19462e8` (the change below; only docs were committed after it).
* Tools (in `docs/evidence/e19/`): `sample.ps1` samples every `chaos.exe` process once a
  second (working set, private bytes, cumulative CPU); `summarize.sh` sums CPU-seconds
  per role (each process's last sample) and the peak total working set; `idle.ps1` starts
  3 nodes with no clients, waits 10 s, then measures 30 s. Raft log entries were counted
  from the `meta-<n>.db` files after each idle run (a throwaway reader, not committed).
* Design record: ADR-0015. Checks at `19462e8` (fmt, vet, staticcheck, build, short and full tests,
  `TestCluster*` 10/10): raw `docs/evidence/e19/checks.txt`, all pass.

**Diagnosis.** Three idle nodes at the chaos timings used 2.6–2.75 cores. A 10 s CPU
profile of the Raft leader (scratch build with `net/http/pprof`, not committed): 37% under
`meta.(*Node).run`, of which 19% persisting the hard state after a commit advance and 17%
appending proposals; 13% in the HTTP sender and 10% in the message handler (profile file
not kept). Each ownership round made 7 KV ops
(heartbeat, 2 peer reads, 4 shard reads), each a Raft entry, and every commit advance on
every node was its own synced SQLite transaction.

**Change (`19462e8`).** (1) `kv.Op.Also`: extra keys read in the same log entry, so a
round is 1 entry (claims stay separate CAS ops). (2) `meta.Storage` writes a commit-only
hard-state change with the next append or on close instead of syncing it alone; term and
vote are still synced first. New tests: a crash that loses the pending commit still
recovers every committed entry; the commit is carried by the next append.

Idle 3-node cluster, 4 shards (raw `before/idle-*.txt`, `after/idle-*.txt`):

| timings | CPU over 30 s, 3 nodes (before → after) | Raft log entries in ~40 s run (before → after) | working set per node |
|---|---|---|---|
| `tenacity server` defaults (50 ms tick, 500 ms rounds) | 6.98 s = 0.23 cores → 4.00 s = 0.13 cores | 1,632 → 243 | 22–66 MB → 21–23 MB |
| chaos harness (20 ms tick, 100 ms rounds) | 82.4 s = 2.75 cores → 4.97 s = 0.17 cores | 5,702 → 1,190 | 24–67 MB → 21–23 MB |

243 entries in 40 s is the expected 3 nodes × 2 rounds/s. The idle remainder (0.13 cores at
the defaults) was not profiled.

Load, 1,000 workflows, 4 workers, 4 shards, no kills or injected crashes:
`chaos [-cluster-nodes 3] -workflows 1000 -workers 4 -kill-every 0 -p-before 0 -p-after 0 -p-wf 0`
(raw `before/load-*`, `after/load-*`: samples CSV + report JSON; all PASS, 0 duplicates):

| run | wall time (chaos report) | server CPU-seconds | worker CPU-seconds | peak working set, all processes |
|---|---|---|---|---|
| single node, before | 43.6 s | 27.3 | 9.3 | 140 MB |
| single node, after (code path unchanged) | 71.6 s; rerun 24.7 s | 31.4; rerun 28.2 | 9.4; 9.1 | 139; 138 MB |
| 3-node cluster (chaos timings), before | 51.1 s | 100.8 | 7.5 | 288 MB |
| 3-node cluster (chaos timings), after | 39.0 s | 34.6 | 8.4 | 197 MB |

Server memory stays 34–39 MB per process and workers 20–32 MB in every run.

Kill runs, the E18 command at `19462e8` (raw `after/cluster-chaos-1000-seed{1,2,3}.*`):

| seed | completed | node kills | worker deaths | effects applied | dup / missing | signals failed | approval timeouts | violations | all shards served again p50 / max | result |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 1000/1000 | 21 | 198 | 1,976 | 0 / 0 | 0 | 24 | 0 | 1,166 / 1,935 ms | PASS |
| 2 | 1000/1000 | 12 | 165 | 1,997 | 0 / 0 | 0 | 3 | 0 | 1,133 / 1,921 ms | PASS |
| 3 | 1000/1000 | 20 | 170 | 1,996 | 0 / 0 | 0 | 4 | 0 | 1,156 / 1,919 ms | PASS |

E18 had 1,351–1,544 ms p50 and 2,272 ms max for the same measurement.

**Limitations:**
* One run per configuration (two for the single-node load). Wall time on this laptop is
  noisy: the single-node run, whose code did not change, took 24.7–71.6 s. Compare
  CPU-seconds, not durations; even those vary by about 15% (27.3–31.4 s single node).
* Sampling is once a second per process; the last second of each process may be missing.
  Disk I/O and network traffic were not measured.
* The kill-run gain in shard re-serve time (about 1.15 s vs 1.35–1.54 s median) is three
  runs each, different kill schedules; plausible (shorter ownership rounds) but not a
  controlled comparison. Approval timeouts were 31 in total vs 22 in E18; they count
  workflows whose 30 s approval window closed first, not failures.
* Lazy commit persistence is covered by unit tests and these runs, not by the
  deterministic simulator (raftsim uses in-memory storage).
* The metadata log still has no compaction; it now grows by 1 entry per node per round
  (2/s per node at the defaults). (Compaction added in E20.)

## E20 — Raft snapshots; a message-storm bug found on the way · measured

* Date: 2026-11-18 · LAPTOP-A · code: `f27d315` (snapshots, ADR-0016) + `4940e7f`
  (bounded reply-driven appends). Simulator results are from the tree committed as
  `4940e7f` (raft.go and sim.go byte-identical; only a test's pinned seeds changed after).
* All raw output is in `docs/evidence/e20/`. The final simulator batch is in
  `sim-runs.txt` with `.json` summaries. `sim-runs-v1-oom.txt`, `-v2-…` and `-v3-…` are
  the rejected attempts described below.
* Checks (fmt, vet, staticcheck, build, full tests, `TestCluster*` 10/10, meta snapshot
  tests 5×): `checks.txt`, all pass.

**Simulator, final code** (`raftsim`, 2 parallel, swarm profiles; 4 in 5 seeds compact,
every 2–100 entries):

| run | seeds | result | snapshots made / installed |
|---|---|---|---|
| Raft core | 10,000 | **0 violations** (heal p50 26, p99 572, max 2,643 steps) | 1,591,082 / 336,920 |
| replicated KV + linearizability (`-kv`) | 2,000 | 0 violations, 96,018 ops, 23,785 retries deduplicated | 82,312 / 46,046 |
| shard ownership + fencing (`-own`) | 1,000 | 0 violations, 110,677 stale writes fenced | 53,469 / 23,661 |
| control: leaders read locally | 10,000 | 41 seeds flagged (expected) | |
| control: no dedup | 1,000 | 785 seeds flagged (expected) | |

New check, *Snapshot Safety*: an installed snapshot must carry the state digest every
node had at that index, end on the committed entry's term, and never move a node
backwards. Log Matching and Leader Completeness skip compacted prefixes.

**Mutation testing** (`PARALLEL=2 bash scripts/mutate-raft.sh 1000`; `raft.go` sha256
identical before and after):

| planted bug | seeds failing (of 1,000) | first violation |
|---|---|---|
| leader commits old-term entries (Figure 8) | 4 | LeaderCompleteness |
| vote ignores log up-to-date check | 906 | LeaderCompleteness |
| follower commits past last new entry | 14 | StateMachineSafety |
| vote not persisted | 2 | ElectionSafety |
| truncate on every append | 271 | LeaderCompleteness / Liveness |
| *new:* installed snapshot not handed to the state machine | 729 | Panic (apply gap) |
| *new:* stale snapshot installed (rolls back) | 408 | Panic (compacted access) |
| *new:* snapshot records the current term, not the entry's | 448 | Panic (Compact check) |
| *new:* follower acks its last index instead of its commit | 13 | Panic / Liveness |

9 of 9 caught. The new mutants mostly trip internal assertions (panics, recorded as
violations) before a property check fires.

**Bug found: reply-driven message storms (old, not caused by snapshots).** The first
10,000-seed run on `f27d315` died with `out of memory` (`sim-runs-v1-oom.txt`). A guard
added to raftsim (more than 200,000 messages in flight is a `MessageStorm` violation)
found 7 seeds. Seeds 2502, 8221 and 8615 also storm on the pre-snapshot code `cc1a9f5`
with the same guard. Cause: a leader answered every `MsgAppResp` with another append, so
duplicated messages multiplied reply chains. E15 did not flag it because nothing bounded
in-flight messages; its 58M duplicated messages and 1,636 s wall time fit that. Here the
same seed count needed 9.4M and 198 s.

Fixes tried:
* **v2:** send only on progress and ignore stale rejections. Storms were gone, but
  7 seeds failed liveness: catch-up fell to one batch per round trip.
* **Probe/replicate pipelining:** 2 seeds still failed liveness. Out-of-order batches
  kept forcing probes.
* **v3:** a per-tick budget on all reply-driven appends. 2 seeds failed liveness
  (44 and 4477, which pass on the old code).
* **Final:** replies that advance `match` always send (at most one per advance); stale,
  duplicated or rejecting replies send only within a budget of 8 per follower per tick.
  All 16 problem seeds pass, and so do all 10,000.

**Real cluster:** the E18 command at `4940e7f`, 3 node processes, default
`SnapshotEvery` 1,000 (raw `cluster-chaos-1000-seed*.txt/.json`, meta logs
`*-metalog.txt`):

| seed | completed | node kills | dup / missing | signals failed | approval timeouts | violations | shards re-served p50 / max | meta log after run |
|---|---|---|---|---|---|---|---|---|
| 1 | 1000/1000 | 14 | 0 / 0 | 0 | 91 (rerun: 22) | 0 | 1,175 / 2,083 ms | snapshot @1000 (1,384 B) + 600 entries |
| 2 | 1000/1000 | 14 | 0 / 0 | 0 | 41 | 0 | 1,156 / 1,668 ms | snapshot @1000 (1,630 B) + 515 entries |
| 3 | 1000/1000 | 19 | 0 / 0 | 0 | 54 | 0 | 1,201 / 2,573 ms | snapshot @2000 (2,601 B) + 95 entries |

Every node compacted, and nodes killed and restarted mid-run caught up (all three logs
end at the same index).

**Limitations:**
* **Approval timeouts are noisy:** seed 1 gave 91 and then 22 on this code, and 24 (E19)
  and 38 (`baseline-cc1a9f5-seed1.txt`) on the previous commit. They count workflows whose
  30 s approval window closed first, not failures, but 91 is the highest seen and the
  spread is not explained.
* **Session growth:** snapshots grow with client sessions (one per node process; never
  expired). 1.4–2.6 KB here.
* **No HTTP snapshot transfer in the simulator:** raftsim exercises snapshot transfer in
  its own network model. Over HTTP it is covered by `TestClusterFollowerCatchesUpViaSnapshot`
  and these runs.
* **Budget not tuned:** the value 8 was picked, not tuned. Heal-time convergence stays
  close to the 3,000-step bound for the worst profiles (max 2,643).

## E21 — M5 agent layer on a real model (OpenRouter, free tier) · measured

* Date: 2026-11-18 · LAPTOP-A · branch `m5/agent-budgets`. Code: ADR-0017 (budgets, approval),
  replay debugger, ADR-0018 (traces), research agent, plus the fixes this run forced
  (reasoning headroom, empty-answer handling, Wikipedia pacing); all committed together
  with this entry.
* Model: `baidu/ernie-5.5-flash-preview:free` via OpenRouter, no fallbacks; listed price
  $0/token, so dollar budgets (cap $0.50 per run) stayed at $0. Tools: live Wikipedia API.
  One server + one worker on the laptop (SQLite, 4 shards).
* Raw output in `docs/evidence/e21/`: run transcripts, published reports, full histories
  (`history-*.json`), trace trees and OTLP payloads (`trace-*`), replay timelines,
  `replay-check.txt`, `checks.txt`. The API key is not in any of them (checked by grep).

| run | what happened | LLM calls (activities) | tokens in / out (provider) | wall to close |
|---|---|---|---|---|
| live-1 | first run; plan call got HTTP 429 (marked not billed, reservation released, retried after 5 s); Wikipedia answered 18 attempts with 429, retried by the engine until success; **synthesis returned no text** (`stop=length`, 900/900 tokens spent on reasoning); publish rejected | 18 (1 not billed) | 14,154 / 2,986 | 2 m 35 s (incl. approval) |
| live-2 | after the fixes below; 3 sub-questions × 4–5 tool calls, cited report, approved and published | 17 | 12,998 / 3,825 | 1 m 10 s (incl. approval) |
| live-3 | **worker and server hard-killed** (`taskkill /F`) 9.6 s in, with 2 LLM calls in flight; both restarted 11 s later on the same data dir | 15 (2 outcome unknown) | 11,202 / 7,323 | 2 m 45 s |

**Crash run (live-3) accounting.**
* The 2 in-flight calls failed at their 2-minute start-to-close timeout. The workflow then
  kept their reservations as `keep` ("may have been billed") and retried them after 5 s.
* Budget ledger: 15 `reserve`, 13 `settle`, 2 `keep`, which matches the history exactly.
  Spent = 43,092 tokens, which includes the two kept upper bounds.
* OpenRouter's own counter for the key (`free_model_daily_requests.used`) went from 378
  to 392, i.e. **+14 provider requests for 15 recorded attempts**: 13 completed, plus one
  of the two killed calls that had reached OpenRouter. If recovery had re-run completed
  calls, the count would be at least 26.
* Limitation: the counter lags. It moved +3 between two reads before the run started, so
  this comparison is ±3, not exact.

**Problems the real model found, and the fixes** (none showed up with the fake model):
* **Reasoning is mandatory on this model.** `reasoning: {"enabled": false}` → HTTP 400
  "Reasoning is mandatory". `effort: low` still spent 900/900 output tokens on reasoning.
  `reasoning.max_tokens: 200` used 652 reasoning tokens and still hit the limit.
  * Fix: `Input.ReasoningTokens` (CLI default 3,000) is added to every call's `max_tokens`.
  * An empty answer or report is now reported as such (finding error / raw findings)
    instead of being published blank.
* **Wikipedia rate limits.** Three parallel tool loops burst the API and got HTTP 429. The
  engine's activity retries absorbed it (attempt 7 succeeded), but each search waited up to
  ~60 s.
  * Fix: request starts are spaced ≥300 ms per process. live-2 still saw 15 retried
    attempts; live-3 saw 0.
* **Thin sources.** Pages are cut at 3,000 characters, so the "degradation" section of
  *Lithium-ion battery* was never read. The model said so in its report instead of
  inventing a citation (`report-live-2.md`, last paragraph). Not fixed: reading a named
  section would need a section tool.

**Replay debugger as a deploy gate** (`research-agent replay -check`, `replay-check.txt`):
* live-2 and live-3 replay OK against the final code.
* live-1 and the offline `demo-1` **diverge**: the `research.publish` input differs.
  Today's change trims the report (`strings.TrimSpace`) and replaces an empty report with
  the raw findings, so old histories no longer replay.
* That is the gate working on a real incompatible change. There is no workflow-versioning
  API to keep old runs replayable (deferred).

**Traces** (`trace-*.txt`, `trace-*.otlp.json`): each run is one trace with deterministic
IDs.
* `chat <model>` client spans carry `gen_ai.*` token attributes.
* Failed LLM attempts carry `billed: no / unknown`.
* There are approval-wait spans, and the 24 h approval timer is marked "unfinished when
  the run closed".
* Not verified against a real backend: the OTLP JSON shape is unit-tested, but no
  collector or Jaeger instance received it.

**Limitations**
* Three runs, one question type, one model, one machine. This shows the mechanisms work
  on a real provider; it is not a quality or latency benchmark.
* Token counts are the provider's reported usage. Dollar accounting is exercised only at
  $0 prices here; the paid-price path is unit- and integration-tested with a fake
  provider.

## E22 — Engine benchmarks (DESIGN §8), and a client connection bug they exposed · measured

* Date: 2026-11-18 19:29–19:38 UTC · LAPTOP-A (see Hardware; data on the NVMe `%TEMP%`) ·
  commit `50a597c` (clean tree for the code; the bench report records `vcs_modified=true`
  only because `docs/evidence/e22/` was untracked) · Go 1.27.4.
* Command (3 runs at `synchronous=FULL`, then 1 diagnostic run at NORMAL):
  `bench -scenario all -duration 10s -out docs/evidence/e22/bench-runN.json`
  (`-synchronous NORMAL -out bench-normal.json` for the diagnostic run).
  Each data point starts a fresh server process on a fresh data dir. The client and the
  worker run in the bench process and talk to the server over HTTP on localhost. 16
  pollers per kind. Chain points have a 2 s warm-up and a 10 s measurement window.
* Scenarios (0 model calls):
  * **starts**: C clients call StartWorkflow in a loop on a queue no worker polls. Shows
    starts/s and the start call's latency.
  * **chain**: workflow `Chain` runs 5 no-op activities in sequence. K workflows are kept
    in flight. Shows completed workflows/s, end-to-end latency (`ClosedAt − CreatedAt`
    from the server), and **activity dispatch latency**: when the server leased the task
    minus when it became visible, for first attempts. The server stamps both times on the
    task (`visible_at`, `dispatched_at`, added for this benchmark).
  * **shards**: the chain at K=32 for 1, 2, 4 and 8 shards.
* Raw output: `docs/evidence/e22/bench-console.txt`, `bench-run{1,2,3}.json`,
  `bench-normal.json`. The table gives the **median of the 3 FULL runs**. Every run's
  numbers are in the console file.

| scenario | point | throughput | latency p50 / p99 | dispatch p50 / p99 |
|---|---|---|---|---|
| starts | 1 client | 280 starts/s (runs: 546, 262, 280) | 3.4 / 7.8 ms | — |
| starts | 4 clients | 373 starts/s (986, 368, 373) | 10.0 / 28.3 ms | — |
| starts | 16 clients | 389 starts/s (682, 387, 389) | 25.7 / 201 ms | — |
| starts | 64 clients | 387 starts/s (355, 387, 396) | 95 / 1,063 ms | — |
| chain | 1 in flight | 12.3 wf/s = 61.5 activities/s | e2e 75.7 / 94.0 ms | 3.15 / 7.24 ms |
| chain | 8 in flight | 14.8 wf/s = 74.0 act/s | e2e 451 / 1,042 ms | 17.5 / 99.5 ms |
| chain | 32 in flight | 13.1 wf/s = 65.5 act/s | e2e 1,772 / 3,638 ms | 57.4 / 395 ms |
| shards | 1 shard, K=32 | 9.8 wf/s | e2e 2,312 ms p50 | 78.1 / 467 ms |
| shards | 2 shards | 12.1 wf/s | e2e 1,799 ms p50 | 62.9 ms p50 |
| shards | 4 shards | 13.0 wf/s | e2e 1,560 ms p50 | 51.1 ms p50 |
| shards | 8 shards | 19.3 wf/s | e2e 1,071 ms p50 | 37.6 ms p50 |

Diagnostic run at `synchronous=NORMAL` (1 run, same commit; the database survives a
process crash but not a power cut):
* starts: 1,340 / 2,143 / 2,439 / 3,047 starts/s for 1 / 4 / 16 / 64 clients.
* chain: 68.9 / 151.9 / 160.4 wf/s for 1 / 8 / 32 in flight, with a dispatch p50 of
  0.52 ms at 1 in flight.
* shards: 62.5 / 111.0 / 161.4 / 204.9 wf/s for 1 / 2 / 4 / 8 shards.

**Reading it**
* **fsync dominates at FULL.** One client's start costs 3.4 ms at FULL and 0.52 ms at
  NORMAL. A 5-activity workflow takes 75.7 ms at FULL and 9.9 ms at NORMAL, and every
  durable commit on its path pays a flush on this disk. *Correction (E25): this entry
  first estimated about 11 commits per workflow. The commit counters added in E25 measure
  about 26 (≈330 commits/s at ≈12.5 workflows/s), because task leases and polls are
  commits too.*
* **Throughput plateaus at about 13–15 wf/s (65–75 activities/s) on 4 shards at FULL.**
  More in-flight work adds queueing, not throughput: dispatch p50 rises from 3 ms to
  57 ms. At NORMAL the same plateau is about 160 wf/s.
* **Shards help, but sub-linearly at FULL:** 9.8 → 19.3 wf/s from 1 to 8 shards (2.0×).
  At NORMAL it is 62.5 → 204.9 (3.3×). All shard files sit on one disk, so their flushes
  share the device. That explanation is a hypothesis; it was not measured separately.
* **The first run of every series is faster at starts with 1–16 clients** (546 vs
  262–280 starts/s for 1 client). This held in all three series run today, the two
  earlier ones included. Chain and shards points do not show it. The cause is examined in
  "Run-to-run variance" below. Medians are used for that reason.

**A real bug the benchmark exposed (fixed in `50a597c`).** The first full NORMAL run,
on the code before the fix, measured **0 completed workflows** for 3 of the 4 shard
counts (`prelim/before-fix/`).
* **Cause.** The SDK client used Go's default HTTP transport, which keeps 2 idle
  connections per host. With 32 workflows in flight, each polling for its result every
  2 ms, nearly every request opened a new TCP connection. On Windows the closed sockets
  pile up in TIME_WAIT and use up the ephemeral port range.
* **Controlled A/B** (`ab-console.txt`, `ab-after.json`; the "before" run crashed before writing its JSON): the same
  `-synchronous NORMAL` run with the old and the fixed binary, each started after
  TIME_WAIT drained below 300.

| | TIME_WAIT at end | points with 0 completions | outcome |
|---|---|---|---|
| before (2 idle conns/host) | **16,376** (the range is 16,384) | 4 of the 6 chain/shard points that ran | bench process died: `program exceeds 10000-thread limit` (10,154 goroutines in the dump) |
| after (256 idle conns/host) | **20** | 0 of 7 (0 client errors) | completed; chain K=32: 171 wf/s |

* Every user of `sdk/client` is affected, workers and CLIs included, once they run more
  than a couple of concurrent callers. The E6–E18 crash tests ran at lower request rates
  and passed. They did not hit the limit, but they paid the reconnect cost.
* The bench used to drop a client goroutine silently on its first error. It now counts
  `client_errors` per point. Every point in the final runs shows 0.

**Run-to-run variance: the disk slows down under sustained fsync load**
(`idle-experiment.txt`, same commit). Two trials, each a 120 s idle pause followed by two
back-to-back `-scenario starts -clients 1,4` runs:

| trial | run a (right after the pause): 1 / 4 clients | run b (≈20 s later): 1 / 4 clients |
|---|---|---|
| 1 | 554 / 1,006 starts/s | 509 / **367** starts/s |
| 2 | 497 / 984 starts/s | 566 / **381** starts/s |

* The first ~20–30 s of sustained fsync-heavy writing after an idle period run about 2×
  faster, and then throughput drops to a steady state. That fits the full runs too:
  run 1 is fast for the first starts points and slow by the 64-client point, while runs
  2 and 3 start right after 2 minutes of load.
* So runs 2–3 show the steady state, and the medians above reflect it.
* Likely causes are the SSD's write cache or thermal throttling. Neither was confirmed.

**Recovery time after a worker kill** (DESIGN §8). This is `cmd/chaos` with the E6
configuration, re-run at this commit:
* `chaos -workflows 500 -workers 4 -kill-every 1s -seed N -out docs/evidence/e22/chaos-recovery-sN.json`,
  for N = 1, 2, 3.
* Faults: external kills plus crash hooks (0.005 before an activity, 0.01 after it but
  before reporting, 0.005 before completing a workflow task).
* Timings: 1 s heartbeat timeout; no server kills. Console: `chaos-recovery-console.txt`.
* Recovery = time from a worker's death until another worker finished the task it held.
  Detection = time until the server noticed the lost lease.

| seed | worker deaths | orphaned tasks | recovery p50 / p90 / p99 / max | detection (activity) p50 / p99 | effects dup / missing | verify |
|---|---|---|---|---|---|---|
| 1 | 87 | 345 | 1.88 / 2.48 / 4.41 / 4.66 s | 1.04 / 1.43 s | 0 / 0 (of 1,000) | 500 replayed, 0 violations |
| 2 | 76 | 373 | 1.97 / 2.48 / 4.19 / 4.82 s | 1.04 / 1.24 s | 0 / 0 | 500, 0 |
| 3 | 86 | 421 | 2.01 / 2.79 / 4.67 / 4.86 s | 1.05 / 1.29 s | 0 / 0 | 500, 0 |

* This is in line with E6 (p50 1.6–1.9 s, p99 4.0–4.9 s) after the M3–M5 changes and the
  client fix.
* Detection sits right at the 1 s heartbeat timeout. The rest of the recovery time is
  queueing behind the burst of 500 workflows started at once. For workflow tasks, the
  2 s task lease sets the floor. Always quote these numbers together with the timeout
  settings.

**Limitations**
* One laptop with desktop background load, on Windows. fsync cost and its sharing across
  files are disk- and OS-specific. A Linux server with a different SSD would give
  different absolute numbers.
* The client, the worker and the server share the 8 logical CPUs, and HTTP runs over
  loopback.
* The activities do nothing. This measures engine overhead, not agent work: an LLM call
  takes seconds (E24), which dwarfs it.
* 10 s windows, 3 runs. p99 at 64 clients swings between 746 and 1,385 ms across runs.

## E23 — Agent acceptance gate: 3 × 1,000 research workflows under worker kills · measured

* Date: 2026-11-18 18:52–19:01 UTC · LAPTOP-A (8 logical CPUs, Windows 11) ·
  Go 1.27.4 · SQLite synchronous=FULL, 4 shards. Code: `cmd/agentgate` (ADR-0019), at
  commit `c9b2194`. The binary was built from the working tree just before that commit;
  afterwards only gofmt whitespace changed in its files.
* Command, once per seed 1, 2, 3:
  `agentgate -workflows 1000 -workers 4 -kill-every 1s -seed N -out docs/evidence/e22/agentgate-seedN.json`
  (defaults: crash probability 0.002 before an activity runs, 0.004 after it ran but before
  it is reported, 0.002 before a workflow task completes; fake provider 3% HTTP 429, 0–50 ms
  latency; LLM activity timeout 3 s; 1 in 5 runs on a tight token budget with human
  top-ups; 1 in 5 publications rejected).
* Workload: the real research agent (`examples/research`). Each run makes a plan call,
  then 3 parallel tool loops (search, read, answer), then synthesis, an approval, and
  publish: about 11 LLM calls and 6 tool calls per run. The workers use the real OpenRouter
  provider code against a fake OpenAI-compatible server over HTTP. **0 real model calls.**
* Raw output: `docs/evidence/e22/agentgate-console.txt`, `agentgate-seed{1,2,3}.json`.

| seed | worker deaths (external + self) | LLM calls billed | max billed per key | billed, response lost | ledger < billed | publish dup / missing / unwanted | lost runs | verify (replayed) | wall |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 286 (139 + 147) | 11,461 | 1 | 461 | 0 | 0 / 0 / 0 | 0 | 0 violations (1,000) | 169.5 s |
| 2 | 261 (133 + 128) | 11,381 | 1 | 381 | 0 | 0 / 0 / 0 | 0 | 0 violations (1,000) | 169.4 s |
| 3 | 295 (133 + 162) | 11,466 | 1 | 466 | 0 | 0 / 0 / 0 | 0 | 0 violations (1,000) | 169.4 s |

**Totals over 3,000 runs.**
* **842 worker deaths:** 405 external hard kills and 437 self-crashes. 143 of the
  self-crashes came right after a model call returned but before its result was
  reported.
* **All 3,000 runs completed.**
* 34,308 billed LLM calls, **each idempotency key billed exactly once**, and every
  completed LLM activity was billed.
* 1,004 HTTP 429s took the not-billed path: the reservation was released and the call
  retried.
* 1,308 calls were billed but their response was lost to a kill or a timeout. For each
  of these, the ledger kept the reservation. **No run's ledger was below what the
  provider billed.** 1,107 runs over-count, by 23% in total (9,220,587 ledger tokens vs
  7,488,070 billed): this is the safe cost of keeping an upper bound when the outcome is
  unknown (ADR-0017).
* Publish: 2,400 approvals produced **exactly 2,400 effects**, with 0 duplicates and 0
  effects for the 600 rejected runs. 43 retried publish attempts were deduplicated by
  the effect ledger.
* 586 of 600 tight-budget runs asked a human for a top-up and continued. The other 14
  fit in their budget.

**What this does and does not show**
* It shows that the agent layer's crash invariants hold at the gate's scale, through the
  same provider code a real deployment runs.
* It does not test model behaviour. The fake model always answers the same way, and its
  output is short. Server kills are not part of this gate; the engine-level harness
  covers them (E9, E18).
* All 3 runs finished in 169.4–169.5 s. The tail is set by the hard-coded 30 s
  start-to-close of tool and publish activities: a killed tool call waits that long. It
  is not a throughput number.

## E24 — Real model, phased hard kills (OpenRouter free tier, `research-agent drill`) · measured

* Date: 2026-11-18 19:07–19:12 UTC · LAPTOP-A · commit `7db5bb2` · model
  `baidu/ernie-5.5-flash-preview:free`, no fallbacks · live Wikipedia · the same question
  for every run: "How does the Raft consensus algorithm handle leader failure?"
* Each drill starts its own server and worker processes, hard-kills them at one phase,
  restarts them on the same data dir after 3 s, and approves every request as "drill".
  The LLM activity timeout is 60 s, so a killed call is detected in at most 60 s.
* Raw output in `docs/evidence/e22/`: `drill-<phase>.txt` (timeline + result),
  `history-live-<phase>.json`, `live-<phase>.md` (published report),
  `drill-console.txt`, and `drill-plan-missed.txt` + `history-live-plan-missed.json` (see
  below). The API key appears in none of them (checked by grep).

| run | fault | LLM activities (completed / failed) | ledger entries | report | wall |
|---|---|---|---|---|---|
| live-none | none (baseline) | 13 / 0 | 13 reserve, 13 settle | cited, published | 15.3 s |
| live-plan | worker hard-killed 0.5 s in, **planning call in flight** | 11 / 1 (timed out at 60 s, retried) | 12 reserve, 11 settle, **1 keep** | cited, published | 83.1 s |
| live-tool | worker crashed itself **after a Wikipedia search ran, before reporting it** | 10 / 0 | 10 reserve, 10 settle | cited, published | 50.6 s |
| live-synth | worker hard-killed 2 s into the **synthesis call** | 12 / 1 (timed out at 60 s, retried) | 13 reserve, 12 settle, **1 keep** | cited, published | 81.1 s |
| live-approval | worker **and server** hard-killed while waiting for the publish approval | 13 / 0 | 13 reserve, 13 settle | cited, published | 20.2 s |

* **Recovery:**
  * Killed LLM calls were retried after their 60 s timeout. The first activity result
    after the kill came at +59.8 s (plan) and +57.9 s (synth).
  * The tool call was re-run after its 30 s timeout (+29.6 s). That is safe because
    Wikipedia reads have no side effects. Wikipedia also rate-limited 3 reads (HTTP 429),
    which the engine retried.
  * After the approval kill, the restarted run took the signal and published in
    0.2 s. The durable timer and the pending approval survived the server restart.
* **Provider-side check.** OpenRouter's `free_model_daily_requests.used` went from 392
  (19:06, before the first drill) to 463 (19:22), i.e. **+71**. The drills recorded 72
  LLM attempts, including the missed run below: 70 completed, plus 2 killed mid-call.
  +71 fits 70 completed calls plus 1 of the 2 killed calls reaching OpenRouter. A kill
  0.5 s in may come before the request is sent. If recovery had re-run a completed call,
  the count would exceed 72.
  * The counter lags: it read 452 at 19:12, right after the drills. 463 is the
    11-minutes-later value.
* **One drill missed its phase and was re-run.** The first `-phase plan` run waited 2 s
  after the plan call was scheduled before killing. The call (2.2 s per history) finished first, so
  the drill reached the publish approval without a kill and stopped, as designed
  (`drill-plan-missed.txt`). Its 11 calls are counted above. The re-run used
  `-kill-after 0s`.
* Ledger = history in every run. Each killed call left exactly one `keep` (reservation
  kept, outcome unknown), and every other call has a matching reserve/settle pair.

**Limitations**
* 5 drills (6 runs), one question, one model, one machine. This shows recovery at each
  phase on a real provider. It is not a latency or quality benchmark.
* The tool-phase fault is a self-crash from a hook, not an external kill: a Wikipedia
  call (~0.3 s) is too short to hit reliably from outside. At the process level the
  effect is the same.
* Recovery time after a killed LLM call is dominated by the configured activity
  timeout (60 s here, 2 min by default), because no heartbeat timeout was set on model
  calls. *Correction (E27): the claim first written here, that heartbeats cannot help,
  was wrong. The worker heartbeats automatically while any activity runs; with a 10 s
  heartbeat timeout, recovery took 8–9 s.*

## E25 — Group commit: 4–6× throughput under concurrency, crash safety unchanged · measured

* Date: 2026-11-18 20:10–20:43 UTC · LAPTOP-A (see Hardware; data on the NVMe `%TEMP%`) ·
  Go 1.27.4 · SQLite synchronous=FULL · branch `m7/group-commit`.
  * The A/B ran at commit `40ca1e3` (group commit).
  * The shard scan, crash tests and low-load runs ran at `6e5730f` (adds commit counters
    only).
* Change (ADR-0020): concurrent `Store.Tx` calls on a shard run back to back in one
  SQLite transaction, each under its own savepoint, and commit once. On by default;
  `-group-commit=false` gives the old path.
* Raw output in `docs/evidence/e25/`: `bench-console.txt` + `bench-gc-{false,true}-runN.json`
  (A/B), `shards-order-console.txt` + JSON, `lowload-console.txt` + JSON,
  `crash-console.txt`, `crash-hard-console.txt` + JSON, `checks.txt`.

**A/B** (`bench -scenario all -duration 10s -group-commit={false,true}`). The runs
alternate off, on, off, on, off, on, so the disk's warm-up effect (E22) hits both sides.
The table gives the median of 3 per side.

| point | off | on | change |
|---|---|---|---|
| starts, 1 client | 278 /s (p99 7.9 ms) | 276 /s (p99 7.9 ms) | none: nothing to batch |
| starts, 4 clients | 376 /s | 391 /s | +4% |
| starts, 16 clients | 384 /s (p50 26.0, p99 205 ms) | **904 /s** (p50 16.0, p99 54.7 ms) | 2.4× |
| starts, 64 clients | 389 /s (p50 107, p99 813 ms) | **2,299 /s** (p50 21.1, p99 88.7 ms) | **5.9×**, p99 9× lower |
| chain, 1 in flight | 12.2 wf/s (e2e p50 76.7 ms) | 12.0 wf/s (77.0 ms) | none (see low-load runs) |
| chain, 8 in flight | 15.1 wf/s (e2e p99 982 ms) | 17.2 wf/s (e2e p99 501 ms) | +14%, p99 halved |
| chain, 32 in flight | 13.4 wf/s (e2e p50 1,599, p99 3,799 ms; dispatch p50 52.9 ms) | **56.5 wf/s** (e2e p50 491, p99 643 ms; dispatch p50 20.4 ms) | **4.2×** |
| shards 1 / 2 / 4 / 8, K=32 | 9.7 / 12.0 / 13.3 / 18.9 wf/s | 67.5 / **89.3** / 59.0 / 50.3 wf/s | best vs best: **4.7×** |

**Why more shards are slower with group commit.** `bench -scenario shards`, 4 runs:
shard counts in ascending order twice and descending twice, so the order cannot cause
the effect. The new counters (`GET /v1/admin/store`) give commits/s and mean batch size
for each measurement window. Steady-state values below exclude the first 3 points of
the first run, which caught the disk's fast warm phase (86 / 133 / 137 wf/s).

| shards (K=32) | wf/s | commits/s (= fsyncs/s) | mean batch | transactions/s |
|---|---|---|---|---|
| 1 | 69–73 | 108–113 | 15.4 | ≈1,700 |
| 2 | 90–93 | 282–293 | 7.7 | ≈2,200 |
| 4 | 55–58 | 348–361 | 4.0 | ≈1,420 |
| 8 | 45–46 | 539–562 | 2.1 | ≈1,160 |

* 32 in-flight workflows spread over more shard files make smaller batches.
* The disk flushes several files in parallel: commits/s rises with the shard count. It
  does not rise enough to make up for the smaller batches.
* On this laptop, **2 shards** is the best trade-off at 32 in flight.
* Without group commit, every transaction is its own flush, so more shards always
  helped (E22). With it, the shard count is a trade-off.

**Low load: no regression** (`bench -scenario chain -inflight 1 -duration 30s`, 5 runs
per side, alternating):

| | e2e p50 (5 runs) | e2e p99 (5 runs) | median p50 / p99 |
|---|---|---|---|
| off | 34.4, 79.0, 75.9, 75.5, 72.2 ms | 115, 103, 202, 95, 91 ms | 75.5 / 103 ms |
| on | 34.1, 78.4, 74.7, 69.7, 84.8 ms | 51, 275, 93, 85, 292 ms | 74.7 / 93 ms |

* With 1 in flight the mean batch is 1.0, so each call runs as a plain transaction.
* The 3 FULL A/B runs had suggested a worse p99 with group commit (122–139 vs 94–95 ms).
  30 s windows show disk outliers of 200–290 ms on both sides, so that gap was noise.
* The first pair of runs (34 ms p50) is the disk's fast warm phase again.

**Crash safety with group commit on** (all at `6e5730f`):

| run | workflows | faults | effects dup / missing / unexpected | verify | result |
|---|---|---|---|---|---|
| `chaos`, single node, E9 settings, seeds 1–3 | 3 × 500 | 7 server kills, 221 worker deaths | 0 / 0 / 0 of 3,000 | 0 violations, 1,500 replayed | PASS ×3 |
| `chaos -server-kill-every 1s -server-down 300ms`, seeds 1–3 | 3 × 1,000 | **244 server kills**, plus worker kills and crash hooks | 0 / 0 / 0 of 6,000 | 0 violations, 3,000 replayed | PASS ×3 |
| `chaos -cluster-nodes 3 -server-kill-every 3s`, seed 1 | 1,000 | 14 node kills, 174 worker deaths | 0 / 0 / 0 of 1,999 | 0 violations | PASS |
| `agentgate`, seed 1 (E23 settings) | 1,000 | 276 worker deaths | publish 0 / 0 / 0 of 800; LLM max billed per key 1; ledger under billed: 0 | 0 violations | PASS |

* The cluster run had 1 approval timeout (1 signal arrived after its run had closed),
  which the harness counts as a valid outcome. E18's cluster runs had 11, 10 and 1. I
  did not investigate it further.
* In the 1 s server-kill runs, recovery is slow (p50 2.7–8.0 s, max 32 s), because the
  server is down about 30% of the time. Those runs test safety, not speed.

**Checks:** gofmt, go vet, staticcheck, go build and
`go test -count=1 -p 2 ./...` were each run separately and all pass (`checks.txt`). The
whole test suite, crash and property tests included, now runs with group commit,
because it is the default. Group-commit unit tests cover:
* a failing call rolled back alone inside a batch;
* a panic re-raised in its caller;
* a later call seeing an earlier one's writes;
* a call cancelled while queued never running;
* durability across reopen;
* `ErrClosed` after Close;
* batching under 400 concurrent calls (5 commits).

**Limitations**
* One laptop disk. The best shard count depends on the device's flush latency and how
  many flushes it can run in parallel; a server SSD will differ.
* The Go race detector cannot run here (it needs cgo). The committer's concurrency is
  covered by the unit tests and the crash runs, not by `-race`.
* A batch runs its calls one after another, so one slow transaction delays the calls
  behind it, which was already true with one connection. The server's transactions are
  short, but this was not measured separately.

## E26 — Fewer fsyncs per workflow (23 → 12); the fencing check's cost · measured

* Date: 2026-11-19 04:20–05:05 UTC · LAPTOP-A · Go 1.27.4 · SQLite synchronous=FULL ·
  branch `m8/fewer-commits`.
  * Breakdown runs at `fa05878` (counters only).
  * The A/B, crash and fencing runs at `924a887` (relaxed lease commits, ADR-0021).
* Raw output in `docs/evidence/e26/`:
  * breakdown: `breakdown-base.json`, `breakdown-relaxed.json`;
  * A/B: `ab-console.txt`, `ab-relaxed-*.json`, `lowload-relaxed-*.json`;
  * crash runs: `crash-console.txt`, `crash-hard-console.txt`, `crash-2k-console.txt` + JSON;
  * fencing: `fence-bench*.txt`;
  * checks: `checks.txt`.

**Where a workflow's commits go.** `GET /v1/admin/store` now counts transactions per
server operation, and per shard the commits that changed no rows. `bench -scenario
chain -inflight 1,32 -duration 15s` at `fa05878`, 5-activity workflow:

| operation | transactions per workflow |
|---|---|
| start | 1.0 |
| lease workflow task | 6.0 |
| complete workflow task | 6.0 |
| lease activity task | 5.0 |
| complete activity task | 5.0 |
| reaper + timer loops | 0.2–2.3 (these write nothing) |

* At 1 in flight that is **23.1 writing commits per workflow, each one an fsync**. The
  reaper and timer transactions change no rows, so they cost no flush.
* E22 estimated "about 11"; E25 corrected that to about 26 commits, which counted the
  empty ones too.
* 11 of the 23 only record a lease. ADR-0021 commits those, and heartbeats, at
  `synchronous=NORMAL`:
  * they survive a process crash;
  * they become durable with the next synced commit;
  * lease tokens get a per-boot floor, so a lease lost to power failure is never
    reissued with the same token.

**A/B** (`bench -scenario chain -inflight 1,8,32 -duration 15s -relaxed-leases={false,true}`,
alternating false, true × 3; medians of 3; 4 shards):

| in flight | fsyncs/wf off → on | wf/s off → on | e2e p50 off → on | e2e p99 off → on |
|---|---|---|---|---|
| 1 | 23.2 → **12.1** | 12.5 → **19.3** | 74.9 → **47.2 ms** | 90.9 → 63.0 ms |
| 8 | 20.3 → 10.0 | 18.4 → **35.2** (1.9×) | 405 → 211 ms | 487 → 369 ms |
| 32 | 6.0 → 5.6 | 60.5 → 66.3 (+10%) | 478 → 442 ms | 612 → 627 ms |

* The first "off" run hit the disk's fast warm phase (24.2 wf/s at 1 in flight, 41.2 at
  8); the median sets it aside.
* At 32 in flight, group commit already shares each flush among about 4 transactions,
  so removing lease fsyncs changes little.

**Low load** (`-inflight 1 -duration 30s`, 5 alternating pairs):

| | e2e p50 (5 runs) | e2e p99 (5 runs) | wf/s (5 runs) | median p50 / p99 / wf/s |
|---|---|---|---|---|
| off | 83.3, 84.2, 83.2, 81.2, 85.2 ms | 100, 97, 119, 106, 112 ms | 11.3, 11.2, 11.0, 11.5, 10.9 | 83.3 ms / 106 ms / 11.2 |
| on | 50.1, 50.3, 48.6, 50.6, 52.3 ms | 67, 64, 67, 65, 113 ms | 17.8, 18.1, 18.5, 17.8, 16.8 | **50.3 ms / 67 ms / 17.8** |

* At low load, end-to-end p50 drops 40% (83 → 50 ms) and throughput rises 59%, with no
  overlap between the two sides in any run.
* fsyncs per workflow: 23.0–23.1 off, 12.0 on, in every run.

**Crash safety with relaxed leases** (all at `924a887`, every run PASS, 0 invariant
violations, every run replayed):

| run | workflows | faults | effects dup / missing / unexpected |
|---|---|---|---|
| `chaos`, E9 settings (server kill every 5 s), seeds 1–3 | 3 × 500 | 5 server kills, 213 worker deaths | 0 / 0 / 0 of 3,000 |
| `chaos -server-kill-every 1s -server-down 300ms`, seeds 1–3 | 3 × 1,000 | 113 server kills | 0 / 0 / 0 of 6,000 |
| same, seeds 1–3 | 3 × 2,000 | **265 server kills**, 1,094 worker deaths | 0 / 0 / 0 of 12,000 |
| `chaos -cluster-nodes 3 -server-kill-every 3s`, seed 1 | 1,000 | 4 node kills, 133 worker deaths | 0 / 0 / 0 of 2,000 |
| same, seed 1 | 2,000 | 6 node kills, 272 worker deaths | 0 / 0 / 0 of 4,000 |
| `agentgate`, seed 1 (E23 settings) | 1,000 | 231 worker deaths | publish 0 / 0 / 0 of 800; LLM max billed per key 1; ledger under billed 0 |

* Workflows now finish faster, so a run of the same size takes fewer kills. The 1,000
  harsh runs took 113 server kills against 244 in E25. The 2,000-workflow runs bring
  the count back above E25's.
* The cluster runs still had few node kills (4 and 6), so they are weaker evidence than
  E18's 64.
* The 2,000-workflow runs report `signals sent=0` while every run was approved; I did
  not look into how the harness approves at that size.
* Every kill here is a process kill. **Power loss, the case ADR-0021 changes, is not
  exercised.** Its token floor is covered by `TestLeaseTokensRiseAcrossReopen`, which
  rolls a lease back by hand and reopens.

**Cost of the fencing check** (ADR-0013: one `SELECT` of `shard_meta` inside every
write transaction of a fenced shard). The benchmark is `BenchmarkTxFencing`: one lone
`Tx` per iteration that inserts one run. Each configuration ran in its own process,
in alternating order:

| synchronous | unfenced | fenced | difference |
|---|---|---|---|
| OFF (CPU only; 6 runs each) | 115 µs (median; 112–133) | 135 µs (123–149) | **+20 µs** |
| FULL (4 runs each) | 1.32 ms (1.29–1.36) | 1.32 ms (1.30–1.43) | none measurable |

* At `FULL` the check is about 1.5% of a commit, below the run-to-run noise. Under
  group commit it runs once per batch, not once per transaction.
* A first run with `-count 6` in one process showed FULL fenced at 3.1 ms against
  1.4 ms. That was the run order: the fenced case always ran right after the unfenced
  one's 2 s of flushes. Alternating the order in separate processes removed the gap
  (`fence-bench-full-order.txt`), so the first table is kept only as raw output.

**Checks:** gofmt, go vet, staticcheck, go build and `go test -count=1 -p 2 ./...` all
pass (`checks.txt`). New store tests cover:
* the token floor across a reopen after a lost lease;
* relaxed only when the whole batch is relaxed;
* the pragma restored for synced commits;
* the path without group commit;
* the opt-out.

**Limitations**
* One laptop disk.
* The power-loss behaviour is argued (ADR-0021) and unit-tested, not tested by cutting
  power.
* The fencing numbers are per lone transaction on a single shard.

## E27 — A killed model call is retried in 8–9 s instead of ~60 s; streamed calls and stalls · measured

* Date: 2026-11-19 05:05–05:14 UTC · LAPTOP-A · Go 1.27.4 · commit `7f759de` (branch
  `m9/streaming-llm`) · ADR-0022.
* Raw output in `docs/evidence/e27/`:
  * gate: `agentgate-console.txt`, `agentgate-stream-seed{1,2,3}.json`;
  * drills: `drill-console.txt`, `history-e27-{none,synth,plan2}.json`,
    `live-{none,synth,plan}.md` (published reports).
* The API key appears in none of them (checked with grep).

**Correction to E24.** E24 said a killed model call is detected only by its start-to-close
timeout, "because a single provider call cannot heartbeat mid-request". That was wrong.
The worker sends heartbeats automatically while any activity runs. The research agent had
never set a heartbeat timeout on its model calls, so it now does (default 10 s).

**Real model, worker hard-killed mid-call** (OpenRouter free tier,
`baidu/ernie-5.5-flash-preview:free`, the E24 question).
* Command: `research-agent drill -phase {none,plan,synth} -llm-heartbeat 10s`, streaming
  on, call timeout 60 s as in E24, killed processes down for 3 s.

| run | fault | LLM activities (completed / failed) | first activity result after the kill | E24 |
|---|---|---|---|---|
| none | no fault | 12 / 0 | – | – |
| plan (`-kill-after 500ms`) | worker hard-killed 1.1 s in, planning call in flight | 12 / 1 (`no heartbeat … within heartbeat timeout`) | **+9.3 s** | +59.8 s |
| synth | worker hard-killed during the synthesis call | 13 / 1 (same) | **+8.0 s** | +57.9 s |

* Every run finished and published a cited report.
* The first `plan` attempt (default `-kill-after 2s`) missed its window: the planning
  call returned before the kill. E24 had the same miss.
* The synth run also had 12 Wikipedia reads rate-limited (HTTP 429); the engine retried
  them.
* **Provider-side check.** OpenRouter's `free_model_daily_requests.used` went from 3
  (05:10:03) to 56 (05:14:10), i.e. **+53**. The four drill runs recorded 54 model-call
  attempts (12 + 15 for the missed plan run + 14 + 13). The two killed attempts are
  among them, and each was retried once. E24's gap was the same: 71 counted for 72
  recorded.
* Each recovery is n=1 per phase: a demonstration, not a distribution. It equals the
  heartbeat timeout minus the time since the last heartbeat.

**Streaming under the acceptance gate.** Command: `agentgate -workflows 1000 -workers 4
-kill-every 1s -seed {1,2,3}`, with streaming on and `-p-stall 0.01`. A stalled response
is billed, sends one event, then hangs. Workers abort after 500 ms without data.

| seed | wall | worker deaths | streamed / stalled | billed (max per key) | ledger under billed | publish (effects / dup / missing / unwanted) | verify |
|---|---|---|---|---|---|---|---|
| 1 | 84.9 s | 219 | 11,563 / 126 | 11,563 (1) | 0 | 800 / 0 / 0 / 0 | 0 violations, 1,000 replayed |
| 2 | 76.7 s | 205 | 11,531 / 111 | 11,531 (1) | 0 | 800 / 0 / 0 / 0 | 0 violations, 1,000 replayed |
| 3 | 79.0 s | 230 | 11,644 / 100 | 11,644 (1) | 0 | 800 / 0 / 0 / 0 | 0 violations, 1,000 replayed |

* All 3,000 workflows completed and all 3 runs PASS.
* 337 stalled calls were aborted and retried. No call was billed twice. No workflow's
  ledger was below what the provider billed.
* Seed 2 has `with_finding_errors=1`: one sub-question's model calls failed every
  attempt. The workflow still completed and its report says so; the gate allows this,
  and E23 counted the same field.

**Unit tests** (`sdk/agent/openrouter/stream_test.go`):
* a round trip of text, two tool calls split across deltas, usage and model;
* keep-alive comments and CRLF line endings;
* a slow stream that is not a stall (1.2 s of data at 150 ms gaps, with a 300 ms
  timeout);
* stalls before headers and mid-stream, both outcome-unknown;
* error events before output (not billed) and after output (unknown);
* a truncated stream;
* fallback to a JSON answer;
* HTTP errors.

**Limitations**
* One machine and one free model.
* The real provider never stalled during these runs, so stalls were exercised only
  against the fake provider.
* Drill recoveries are single runs.

## E28 — Sticky workflow caches: 3 events per task instead of up to 300; 1.9–3.5× throughput when fsync is not the limit · measured

* Date: 2026-11-19 05:26–05:46 UTC · LAPTOP-A (8 logical CPUs) · Go 1.27.4 · branch
  `m10/sticky-cache` · ADR-0023.
  * Durable A/B at `a15792d` (clean tree).
  * `synchronous=OFF` A/B and the 4-worker run at `934abf9`. The binary reports
    `vcs_modified=true`; the only uncommitted files were docs (DESIGN.md, ADR-0023, this
    evidence folder).
  * Crash runs at `10cb3aa`.
* Raw output in `docs/evidence/e28/`:
  * durable A/B: `ab-full-console.txt`, `r-{10,50,200}-{on,off}-{1,2,3}.json`;
  * `synchronous=OFF` A/B and 4 workers: `ab-off-workers-console.txt`,
    `off-{50,200}-{on,off}-{1,2,3}.json`, `w4-50-{on,off}.json`;
  * crash runs: `crash-console.txt`, `chaos-*.json`, `agentgate-seed1.json`;
  * checks: `checks.txt`.
* What each counter means:
  * **events/task** is history events sent per leased workflow task (server counters);
  * **worker exec** is time inside the worker turning a task into commands: continuing
    a cached run or replaying, plus any full-history fetch. It does not include HTTP or
    JSON decoding.

**Durable A/B.** Command: `bench -scenario chain -inflight 8 -activities N -duration 20s
-warmup 3s -sticky-cache {0,-1}`, at `synchronous=FULL`, 4 shards, one worker. Cache on and
off alternated, 3 reps; medians of 3.

| activities | events/task off → on | worker exec per workflow off → on | wf/s off → on | e2e p50 off → on |
|---|---|---|---|---|
| 10 | 16.0 → 2.8 | 0.75 → 0.22 ms | 18.5 → 18.4 | 420 → 415 ms |
| 50 | 76.0 → 3.0 | 13.7 → 0.88 ms (16×) | 3.2 → 3.2 | 2,201 → 2,198 ms |
| 200 | 298 → 3.0 | 338 → 8.1 ms (42×) | 0.4 → 0.4 | 9,015 → 8,895 ms |

* **At full durability, throughput and latency do not change.** A 200-step workflow
  needs about 920 fsyncs, so the disk sets the pace; replay was never the bottleneck.
* Worker execute time per task stays flat with the cache (0.015–0.020 ms). Without it,
  execute time grows with history length (0.06 → 0.25 → 0.76–0.87 ms).
* The first "on" run at 10 activities hit the disk's fast warm phase (47.7 wf/s,
  158 ms). The median sets it aside.

**When fsync is not the bottleneck** (`-synchronous OFF`, the same commands, alternating,
3 reps; medians):

| activities | wf/s off → on | e2e p50 off → on | worker exec per workflow off → on |
|---|---|---|---|
| 50 | 15.1 → **28.0** (1.9×) | 512 → 265 ms | 17.7 → 1.2 ms |
| 200 | 2.1 → **7.4** (3.5×) | 3,342 → 1,025 ms | 253 → 5.7 ms |

* Every run on each side was within 7% of its median. There is no overlap between the
  sides.
* The gain is larger than the worker execute time alone explains (253 ms per workflow
  against 3.3 s end to end). Without the cache, the server also reads and encodes up to
  300 events per task and the client decodes them, all on the same 8 CPUs as the
  bench's worker and clients.
* 1–4 tails per run reached the worker before it had put the run back into its cache.
  The worker puts it back only after the server answers the completion. Those tails were
  fetched in full, as designed.

**Several workers on one queue** (`-workers 4 -pollers 4`, 50 activities, FULL, one run
per side):
* With the cache on, 2,354 of 9,429 workflow tasks were tails (**25%**), about 1/workers.
  Tasks are not routed to the worker that holds the run (ADR-0023).
* 6,338 times, a worker held a cached run that another worker had since moved on. The
  full history was replayed, as designed.
* The pair's throughput (8.8 vs 3.4 wf/s) is not used. The "on" run came first, right
  after the `synchronous=OFF` runs, which is the disk's fast warm phase.

**Crash tests with the cache on** (the default; every run PASS, 0 invariant violations,
every run replayed; same settings as E26):

| run | workflows | faults | tails served (lower bound) | effects dup / missing / unexpected |
|---|---|---|---|---|
| `chaos -server-kill-every 5s`, seeds 1–3 | 3 × 500 | 5 server kills, 206 worker deaths | 671 | 0 / 0 / 0 of 3,000 |
| `chaos -server-kill-every 1s -server-down 300ms`, seeds 1–3 | 3 × 1,000 | **101 server kills**, 505 worker deaths | 1,117 | 0 / 0 / 0 of 6,000 |
| `chaos -cluster-nodes 3 -server-kill-every 3s`, seed 1 | 1,000 | 5 node kills, 142 worker deaths | 136 | 0 / 0 / 0 of 2,000 |
| `agentgate -workflows 1000 -workers 4 -kill-every 1s`, seed 1 | 1,000 | 235 worker deaths (93 kills, 142 self-crashes) | (not counted) | publish 0 / 0 / 0 of 800; LLM max billed per key 1; ledger under billed 0 |

* About 8% of chaos workflow tasks were tails. Chaos runs 4 worker processes on one
  queue, kills one about every second, and the workflows are short, so this is the
  low-hit-rate case.
* The cache path was still exercised under every fault: workers killed while holding
  runs, self-crashes before completing a task, server restarts that lose the sticky map.
* The tail counts are a lower bound: the harness samples each server's counters every
  200 ms, and counts after a node's last sample before a kill are lost.

**Checks:** gofmt, go vet, staticcheck, go build and `go test -count=1 -p 2 ./...` all
pass (`checks.txt`). New tests:
* `TestContinueMatchesFullReplay` (6 workflow shapes × 60 seeds) and the stale cases;
* `TestStickyHistoryTails` (server tail, fetch, stale token, another worker);
* worker fetch-then-continue, a failed fetch drops the task, a Group shares one cache;
* `TestStickyCacheServesTails` and `TestNoStickyCacheReplaysFullHistories` end to end.

**Limitations**
* One laptop. The bench workflows are no-op activities with tiny payloads. Real agent
  histories carry model responses, which makes full replays costlier than here.
* Memory per cached run is not measured.
* The hit rate with several workers is one run.
* `TestNonDeterminismBlocksRun` runs without the cache. A cached run keeps its code
  until the worker restarts (ADR-0023).

## E29 — Postgres backend: as fast as SQLite next to it, and crash tests pass with Postgres itself killed · measured

* Date: 2026-11-19 06:27–07:13 UTC · LAPTOP-A (8 logical CPUs) · Go 1.27.4 · branch
  `m11/postgres` · ADR-0024.
* Postgres: `postgres:17.12` in Docker Desktop 29.9.3 (Linux VM: 8 CPUs, 5 GB; container
  `--memory 1g`), `fsync=on`, `synchronous_commit=on`, `wal_sync_method=fdatasync`, 4
  shards = 4 schemas. Started by `scripts/pg-dev.sh`.
* Commits:
  * native A/B at `d0c862f`;
  * in-VM costs and A/B, and the server-kill crash runs, at `eb8424b`;
  * Postgres-kill crash runs: 500 workflows at `41751d6`, the fix they needed; 1,000
    workflows at `a8219a9`, which only changes flag help text.
* Raw output in `docs/evidence/e29/`:
  * native A/B: `ab-console.txt`, `{chain,starts}-{sqlite,postgres}-{1,2,3}.json`;
  * in-VM costs and A/B: `vm-ab-console.txt`, `vm/*.json`;
  * native costs: `pg-costs.txt`;
  * crash runs: `crash-console.txt` (server kills; its last run is the failure described
    below), `pgkill-console.txt`, `pgkill-1000-console.txt`, `chaos-pg-*.json`,
    `chaos-pgkill-w{500,1000}-s*.json`;
  * checks: `checks.txt`.

**What one database operation costs.** `go test -bench PG ./internal/store`, 3 runs each.
These measure Postgres alone, not Tenacity code; the native file records no commit.

| | round trip | synced commit | `synchronous_commit=off` commit |
|---|---|---|---|
| from Windows, through Docker Desktop's port forward | 0.81–0.87 ms | 2.4–2.9 ms | 0.61–0.70 ms |
| from a container in the same VM | 0.14–0.17 ms | 1.43–1.51 ms | 0.15–0.16 ms |

* From Windows, every round trip costs 0.8 ms of port forwarding, as much as a SQLite
  commit without fsync. That is a property of this setup, not of Postgres.

**A/B from Windows** (`d0c862f`, before round trips were cut). Command:
`bench [-postgres DSN] -scenario chain -inflight 1,8,32 -duration 10s -warmup 2s` and
`-scenario starts -clients 1,16,64 -duration 10s`; backends alternated, 3 reps, medians.
SQLite on the laptop's NVMe disk, Postgres in the VM.

| | chain wf/s at 1 / 8 / 32 in flight | starts/s at 1 / 16 / 64 clients |
|---|---|---|
| SQLite | 19.4 / 32.1 / 64.0 | 237 / 851 / 2,056 |
| Postgres | 4.6 / 14.1 / 8.1 | 108 / 495 / 648 |

* This compares a local file with a database behind a 0.8 ms network hop. It led to
  `eb8424b`, which sends several statements per round trip: `BEGIN` with its settings,
  each `RELEASE` with the next `SAVEPOINT`, and `COMMIT` with the "did it write" query.

**A/B next to the database** (`eb8424b`). Server and bench both run in containers in the
same VM, so both backends write to the VM's virtual disk and Postgres is one container
network hop away. Same commands, alternated, 3 reps, medians; p50 from the median run.

| | chain wf/s at 1 / 8 / 32 in flight | chain e2e p50 | starts/s at 1 / 16 / 64 clients | starts p50 |
|---|---|---|---|---|
| SQLite | 9.8 / 20.5 / 46.6 | 92 / 342 / 615 ms | 122 / 620 / 1,928 | 7.7 / 24.9 / 29.7 ms |
| Postgres | 11.6 / 34.4 / 46.2 | 76 / 206 / 644 ms | 189 / 1,076 / 1,936 | 5.1 / 14.0 / 31.6 ms |

* **Here Postgres is as fast as SQLite or faster.** At 32 in flight and 64 clients both
  backends are equal, within run-to-run noise.
* Postgres is faster at low concurrency because its synced commit (1.4–1.5 ms) is
  cheaper than SQLite's fsync on the VM's disk, not because of anything in Tenacity.
* SQLite's first rep in each column ran in the disk's fast warm phase (18.0 and 47.6
  wf/s at 1 and 8 in flight). The median sets it aside. One Postgres rep at 32 in flight
  was 28.7 wf/s.
* Commits per workflow are the same on both backends (12 fsyncs and 25–28 transactions
  for a 5-step chain at 1 in flight), as the shared group commit predicts.

**Crash tests on Postgres** (every run PASS, 0 invariant violations, every run replayed;
the E26 settings, plus `-postgres`):

| run | workflows | faults | effects dup / missing / unexpected |
|---|---|---|---|
| `chaos -server-kill-every 5s`, seeds 1–3 | 3 × 500 | 17 server kills, 294 worker deaths | 0 / 0 / 0 of 3,000 |
| `chaos -server-kill-every 1s -server-down 300ms`, seeds 1–3 | 3 × 1,000 | **396 server kills**, 796 worker deaths | 0 / 0 / 0 of 6,000 |
| Postgres SIGKILLed every 6–10 s (`docker kill -s KILL`, then start), seeds 1–3 | 3 × 500 | **9 Postgres crashes** (down 2.6–3.0 s each), 265 worker deaths | 0 / 0 / 0 of 3,000 |
| the same, seeds 1–3 | 3 × 1,000 | **20 Postgres crashes** (down 2.8–4.2 s each), 586 worker deaths | 0 / 0 / 0 of 6,000 |

* **Killing Postgres found a bug.** The first such run (seed 1 at `eb8424b`) aborted:
  `StartWorkflow` returned `internal: conn closed` while Postgres was down. Clients do
  not retry "internal".
* Commit `41751d6` maps lost connections (refused, closed, EOF, SQLSTATE 08xxx, 57P0x,
  53300) to "unavailable" (HTTP 503), which clients retry. Every API operation is safe
  to retry, even after a `COMMIT` whose outcome is unknown. Tested by `TestIsUnavailable`,
  `TestStoreUnavailableIsRetryable`, and by `TestPGTokenFloorRisesOnReconnect`, which
  terminates the writer's backend.
* Each Postgres kill is a real crash: the postmaster dies and Postgres runs crash
  recovery on start. Workers keep being killed as usual. Kills stop once every workflow
  has closed, before the harness verifies.
* `synchronous_commit=off` commits (lease grants) may be lost in such a crash. That is
  the case the per-boot token floor exists for, and it is now exercised: the writer
  reconnects after every kill and raises the floor.

**Checks:** gofmt, go vet, staticcheck, go build, `go test -count=1 -p 2 ./...`, and the
store and integration suites on Postgres all pass (`checks.txt`). New tests:
* the 5 generic store tests and the fencing test run on both backends;
* `TestPGTokenFloorRisesOnReconnect`, `TestPGRelaxedCommitMode`,
  `TestPGGroupCommitIsolatesFailures`, `TestPGShardCountIsFixedAndDataPersists`;
* `TestPathWithURIDelimiters`: a `#` in a SQLite path truncated the file URI. Found
  when repeated subtests (`name#01`) shared a file.

**Limitations**
* One laptop, Docker Desktop. Postgres's fsyncs go to a virtual disk; a database host
  would be slower per round trip and its disk different. The in-VM A/B puts both
  backends on that same disk, so it compares them fairly but says nothing about a real
  deployment.
* The native A/B is from before `eb8424b`. The native runs after it were single runs and
  are not used.
* Postgres was killed, not its machine: the VM kept its page cache, so this exercised
  Postgres's crash recovery but not power loss.
* One writer connection per shard. Concurrency inside a shard and cluster mode on
  Postgres are not implemented (ADR-0024).

## E30 — M12: API keys enforced, a 30 MB image, and the starter recovers a killed worker in about 9 s · measured

* Date: 2026-11-24 23:01–23:04 UTC · LAPTOP-A (8 logical CPUs) · Go 1.27.4 · Docker Desktop
  29.9.3 · commit `2b5f3de` on `m12/ship` · ADR-0025.
* Raw output in `docs/evidence/e30/`: `auth-tests.txt`, `checks.txt`, `starter-kill.txt`,
  `docker.txt`.

**Access control** (`auth-tests.txt`). `TestAuthEndToEnd` runs the real HTTP handler behind
`RequireKeys` on an HTTPS test server and drives it with the SDK client:

| caller | result |
|---|---|
| no key, or an unknown key | 401 `unauthenticated` |
| correct key, server certificate not trusted | TLS handshake fails |
| `client` key: start a workflow | allowed |
| `client` key: poll tasks, read `/v1/admin/store` | 403 `permission_denied` |
| `worker` key: start a workflow | 403 `permission_denied` |
| `worker` key: poll the task, describe the run | allowed |
| CA file that does not exist | every call fails with "CA file: ..." |

`TestParseKeys` checks that 8 malformed keys files are rejected and that no error message
contains a raw key that was pasted in place of its hash. `TestAllowed` covers 14
role/route pairs.

**The starter survives a worker kill** (`starter-kill.txt`, 3 runs). `examples/starter`
against `tenacity dev -no-worker`; the worker was SIGKILLed 2 s into the 5 s `Compose`
activity and restarted at once.

| run | completed after the kill | `LookUp` (finished before the kill) | `Compose` attempts | idempotency key |
|---|---|---|---|---|
| 1 | 8.8 s | ran once | 2 | same on both attempts |
| 2 | 9.1 s | ran once | 2 | same on both attempts |
| 3 | 9.0 s | ran once | 2 | same on both attempts |

The 9 s is the 3 s heartbeat timeout, the reaper noticing it, and a fresh 5 s attempt.

**Packaging** (`docker.txt`).
* The image is 29.8 MB (static binary on distroless, non-root). `version` reports the
  build-time version.
* Its default command refuses to start without API keys (exit 1, the message names the
  three ways out).
* `docker compose up -d --wait` brings up Postgres, the server and a worker. `Greeting`
  and `FanOut(10)` complete through them; the server reports `backend=postgres`.
* The connection string and password appear 0 times in the server's logs.

**Checks** (`checks.txt`). `gofmt -l .` prints nothing; `go vet ./...` and `staticcheck ./...`
pass; `go test -count=1 ./...` passes in 22 packages.

**Limitations**
* The release and CI workflows have not run yet: they run on GitHub after the branch is
  pushed, and the release only on a version tag.
* Cluster mode rejects keys and TLS (ADR-0025).
* TLS was tested with Go's test certificate, not a real CA; `tenacity dev` and the
  compose file run without keys by design.

## E31 — M13: the web console approves a waiting agent run and honors the same keys · checked

* Date: 2026-11-24 23:23–23:27 UTC · LAPTOP-A · Go 1.27.4 · commit `3eb8fef` on
  `m13/console` · ADR-0026.
* Raw output in `docs/evidence/e31/`: `checks.txt`, `console-tests.txt`,
  `browser-checks.txt`. Screenshots: `docs/img/console-*.png`.

This entry records functional checks, not measurements.

**Automated** (`console-tests.txt`).
* `TestConsoleServedWithoutKey`: on a server with keys, `/` and `/ui` redirect to `/ui/`,
  and the page, script and stylesheet load without a key. Every response carries the CSP
  (`script-src 'self'`, `frame-ancestors 'none'`) and `X-Frame-Options: DENY`.
  `/v1/workflows` and a POST to `/ui/` still return 401.
* `TestConsoleNoHTMLSinks`: `app.js` contains no `innerHTML`, `outerHTML`,
  `insertAdjacentHTML`, `document.write`, `eval(` or `new Function`.

**In a browser** (`browser-checks.txt`, Chromium in the desktop app's pane, offline
research agent).
* On a research run waiting for its publish approval, the console showed 18 activities,
  47 events and 11 model calls (2,374 input and 471 output tokens) from the history.
* Approve was clicked in the console; within 4 s the run had published and completed.
* With `-auth-keys`, the console asked for a key and stopped polling. A `client` key
  listed runs; the System page answered "needs an admin key".
* At 375 px wide there is no horizontal scroll.
* Three problems found by these checks were fixed before the commit (listed in the file).

**Checks** (`checks.txt`). `gofmt -l .` prints nothing; `go vet ./...` and `staticcheck ./...`
pass; `go test -count=1 ./...` passes in 22 packages.

**Limitations**
* One browser engine (Chromium). The page uses only standard DOM and `<dialog>`; Firefox
  and Safari were not tried.
* The browser checks ran on the working tree before the commit. Changes after them:
  header alignment and the column order on narrow screens, both visible in the
  screenshots taken from the committed build.
* No cancel or terminate (no API yet), and the console polls rather than streams.

## E32 — M14: workflow code changes while runs are open (GetVersion) · checked

* Date: 2026-11-24 23:30–23:48 UTC · LAPTOP-A · Go 1.27.4 · branch `m14/versioning`
  (base `b1b22ee`) · ADR-0027.
* Raw output in `docs/evidence/e32/`: `checks.txt`, `versioning-tests.txt`,
  `browser-checks.txt`.

This entry records functional checks, not measurements.

**Unit tests** (`versioning-tests.txt`, `sdk/workflow`, 9 tests).
* A run whose history passed the change point on old code replays as `DefaultVersion`
  and completes on the old branch; a run reaching it live records the maximum
  (`version/review` = `{"version":1}`) in the same task as the next command.
* A recorded version replays unchanged even when the code later supports version 2.
* Versions outside the supported range fail the task with `*VersionError` (both the old
  run after its branch was removed and a run recorded by newer code).
* Removing the `GetVersion` call, or moving it earlier, is reported as non-determinism.
* Calling it twice with one change ID records one marker; the sticky-cache path
  (ADR-0023) issues the same commands as a full replay.

**End to end** (`TestVersioningAcrossDeploy`, real HTTP server with 3 shards, one worker
per "deploy", run 3 times, all passed in 0.24–0.25 s).
* Two runs parked after the change point on old code; the new code was deployed.
  `old-1` finished on the old branch (`"DRAFT OF OLD-1"`, no marker in history) and a new
  run took the new one (`"DRAFT OF NEW-1, REVIEWED"`, marker recorded).
* `replay -check` against the new code: 3 runs OK, `review  default: 2, 1: 1`.
* `replay -check` against code with the old branch removed: exit non-zero, both old runs
  `UNSUPPORTED_VERSION`.
* Deploying that code anyway: `old-2`'s task failed with `UnsupportedVersion`, the run
  stayed `RUNNING`; after rolling back to the code with both branches it completed
  (`"DRAFT OF OLD-2"`).
* The first draft of this test expected a run parked *before* the change point to stay on
  the old branch; it took version 1, which is the intended semantics (ADR-0027,
  Consequences). The test was corrected, not the code.

**Console** (`browser-checks.txt`). On `tenacity dev`, the page loads without console
errors and the event log renders a version marker as `change add-review → version 1`.

**Checks** (`checks.txt`, final tree). `gofmt -l .` prints nothing; `go vet ./...` and
`staticcheck ./...` pass; `go test -count=1 ./...` passes in 22 packages.

**Limitations**
* No multi-worker mixed-version fleet was run; each deploy stopped the previous worker.
* Not tested on Postgres or in cluster mode; markers are ordinary events in both stores.
* No benchmark: a marker is one extra event per change per run.

## E33 — M15: Claude and OpenAI providers, a durable tool loop, MCP tools · checked

* Date: 2026-11-24 23:45 – 2026-11-25 00:05 UTC · LAPTOP-A · Go 1.27.4 · branch
  `m15/providers` (base `39e6b7b`) · ADR-0028.
* Raw output in `docs/evidence/e33/`: `checks.txt`, `provider-tool-tests.txt`,
  `live-openrouter.txt` (the machine name is replaced with LAPTOP-A; no key appears).

This entry records functional checks, not measurements.

**Anthropic provider** (`sdk/agent/anthropic`, 8 tests, fake Messages API).
* A response with a thinking block, text and a tool call decodes to text, one tool call
  and usage. Usage is 100 input + 5 cache-write + 50 cache-read = 155 input tokens.
* On the next turn the assistant message goes back with the thinking block and its
  signature unchanged, followed by the tool result.
* Requests carry the refusal fallback opt-in:
  * for `claude-opus-5-5`: `fallbacks: "default"` and the `server-side-fallback-2026-07-01`
    beta;
  * none for `claude-haiku-5-5` or with `NoRefusalFallback`.
  * The tool schema's `required` and `additionalProperties` are kept, as is `effort`.
* A mid-output fallback:
  * the declined attempt's tool call is not returned;
  * its thinking and tool_use blocks are not echoed (the echoed blocks are
    `text,fallback,text,tool_use`);
  * usage sums both attempts: 217 input, 42 output.
* Error classes, each with exactly one HTTP call (SDK retries off):
  * 429 and 529 are not billed and retried;
  * 400, 401 and 404 are not billed and permanent;
  * 500 is outcome-unknown.
* Streaming gives the same result as the non-streamed call, including the signature and
  the tool input assembled from JSON deltas.
* A stream that goes quiet is aborted after the 200 ms stall timeout as outcome-unknown.
* Error events in a stream:
  * `overloaded_error` before output is not billed and retried;
  * after output began, it is outcome-unknown.
  * The SDK reports both with HTTP status 200. This was found by the test and fixed
    by classifying on the error type.

**OpenAI** (`sdk/agent/openai`, 1 test). The request goes to `/chat/completions` with the
key as a bearer token and `max_completion_tokens` (no `max_tokens`).

**MCP client** (`sdk/agent/mcp`, 3 tests, against `mcptest` over both transports).
* The tool list arrives over two pages, with names prefixed.
* Echo returns its text and an embedded resource.
* An `isError` result and an unknown tool (JSON-RPC error) both come back as model-facing
  errors, not activity failures.
* On stdio, the server sends a progress notification and a ping mid-call; both are handled.
* A crashed stdio server fails the call, and the next call starts a new process.
* Over HTTP: one `initialize`, then the session ID and `MCP-Protocol-Version` on every
  request, and an SSE response with a notification before the result.

**End to end** (`TestToolLoop`, `TestMCPToolsInLoop`; real HTTP server; each run 3 times,
all passed).
* `TestToolLoop`: one turn asks for four tools.
  * The results reach the model in order:
    * `5`;
    * `ok on retry` (the tool failed once and was retried);
    * `unknown tool "nope"`;
    * the payment tool's rejection by a human, with the note.
  * The payment tool never ran. The model was called twice; the loop reports 2 turns,
    4 tool calls and the summed usage.
  * `replay -check` passes on the recorded history.
* `TestMCPToolsInLoop`:
  * A workflow lists an MCP server's 3 tools; the model calls two of them.
  * Each call carries a distinct, non-empty idempotency key in `_meta`.
  * The tool list is an activity in history. After the MCP server was shut down, the
    run still replayed with no divergence.

**Live, real model** (`live-openrouter.txt`).
* Setup: `examples/toolagent` with `baidu/ernie-5.5-flash-preview:free` through
  OpenRouter. The question was "What is 17.5% of 2,340, plus 3 to the power of 7?".
* The model asked for `mul` and `pow` in one turn; both activities were scheduled in
  the same workflow task.
* It then asked for `add`, and answered "2,596.5". That is correct: 409.5 + 2,187.
* Totals: 3 model calls, 3 tool calls, 861 + 252 tokens, 20 history events.
* OpenRouter's `free_model_daily_requests` counter read `used: 0` both before and after
  the run, so the counter is not used as evidence here.

**Checks** (`checks.txt`). `gofmt -l .` prints nothing; `go vet ./...` and `staticcheck ./...`
pass; `go test -count=1 ./...` passes in 25 packages.

**Limitations**
* The Anthropic and OpenAI providers were tested against fake servers only: there are no
  Anthropic or OpenAI keys on this machine. Their request and response shapes come from
  the official SDK (Anthropic) and the OpenAI-format client that runs live on OpenRouter.
* No real MCP server was run: Node.js is not installed here. The fake implements the
  2025-06-18 subset the client uses.
* No crash was injected during a live tool loop. Resuming from history is the
  general activity guarantee (shown for agent runs in E23), not re-measured for this loop.
* The README and DESIGN edits were made after `checks.txt` ran (documentation only).

## E34 — M16: cancel and terminate, retention, Prometheus metrics, live trace export · checked

* Date: 2026-11-25 01:03 – 01:25 UTC · LAPTOP-A · Go 1.27.4 · branch `m16/operations`
  (base `f2d3155`) · ADR-0029.
* Raw output in `docs/evidence/e34/`: `checks.txt`, `unit.txt`, `e2e.txt`, `postgres.txt`,
  `live-check.txt`, `browser-checks.txt`. Temporary paths are replaced with `<tmp>`.

This entry records functional checks, not measurements.

**Cancel and terminate** (server and SDK unit tests, `unit.txt`).
* A cancel request appends one `WorkflowCancelRequested` event with its reason and
  schedules a workflow task. A second request adds nothing and is not counted.
* A workflow task that tries to complete without having seen the request is refused
  (`unhandled_events`) and re-dispatched.
* Returning the `Canceled` failure after a request closes the run as `CANCELED`. Without
  a request, it is `FAILED`.
* Cancelling or terminating a closed run returns `not_running`.
* Terminate:
  * closes the run as `TERMINATED` with the reason, and deletes its tasks and timers;
  * the in-flight activity's heartbeat and completion then get `stale_lease`;
  * the workflow ID can be started again.
* In the SDK, after the request:
  * a blocked `Get`, `Receive`, `Await`, `AwaitWithTimeout` and `Sleep` each return
    `ErrCanceled`;
  * a new activity on a cancelable context is not scheduled;
  * `WithoutCancel` clean-up runs and its activity is scheduled;
  * a result that arrived in the same batch as the request is returned rather than the
    error.
* A terminated history replays as closed with no commands. The cached-execution
  (sticky) path delivers the request too.

**Retention** (`unit.txt`, `postgres.txt`).
* With a 24 h retention:
  * a run closed 25 h ago is deleted, with its history;
  * a run closed 2 h ago and an open run started 25 h ago are kept.
* 205 expired runs (more than one 200-run batch) are all deleted in one pass.
* The store test runs on both backends:
  * `ListRuns(ClosedBefore)` returns runs oldest-closed first;
  * `DeleteRun` removes a run's history, tasks and timers;
  * `DeleteRun` refuses an open run (`ErrConflict`), and a second delete returns
    `ErrNotFound`.
  * It passed on SQLite and on Postgres 17. The whole store package also passed against
    Postgres with the new index.

**Metrics** (`unit.txt`). After a scripted sequence (one activity failure and retry, a
completion, a termination, a pending timer), `/metrics` shows exact values:
* 3 runs started; closed 1 COMPLETED and 1 TERMINATED;
* 3 workflow and 2 activity dispatches;
* activity attempts: 1 completed, 1 retried;
* the dispatch-latency histogram count is 2; 1 timer pending.
* Content type is `text/plain; version=0.0.4`.
* Histogram buckets are cumulative, and label values are escaped.

**Trace export** (`unit.txt`).
* The collector refused the first request with 503. The retry delivered both closed
  runs in one batch:
  * statuses `completed` and `terminated`;
  * the configured header on every request;
  * `tenacity_trace_exports_total{result="exported"} 2`.
* With a 1-run queue and no collector, 2 of 3 closures were dropped and counted, without
  blocking.

**End to end** (`TestOperationsEndToEnd`; real HTTP server, 3 shards, a worker, a fake
collector; 3 runs on SQLite and 1 on Postgres, all passed; `e2e.txt`).
* Cancelled while its activity ran:
  * the workflow's clean-up activity ran once, with the reason;
  * the run closed as `CANCELED`;
  * the blocked activity was stopped through its heartbeat.
* Terminated: the run closed as `TERMINATED`, the activity was stopped, and the clean-up
  did not run.
* Both histories replay with no divergence.
* `/metrics` showed both closures.
* The collector received both traces, including the "cancel requested" span event.
* Retention (3 s) then deleted both runs.

**Live** (`live-check.txt`, `browser-checks.txt`). The built binaries were run with the
example worker, `-retention 30s` and the `OTEL_EXPORTER_OTLP_*` variables.
* `tenacity cancel` on a `Reminder` waiting an hour on a timer:
  * the workflow woke;
  * it ran its clean-up `Greet` with the reason;
  * the run closed as `CANCELED`.
* `tenacity terminate` closed another `Reminder` after 4 events.
* A second cancel was refused with `not_running`.
* The stand-in collector received 3 traces in 2 requests, with root statuses
  `completed`, `canceled` and `terminated` and the header set. The header's value
  does not appear in the server log.
* `/metrics` matched what happened:
  * 3 started; 1 completed, 1 canceled, 1 terminated;
  * 7 workflow and 3 activity dispatches;
  * 3 traces exported, 0 failed or dropped.
* In the console, the Cancel button on a running `Reminder`:
  * closed it as `CANCELED`;
  * the reason showed in the event log;
  * the Terminated filter listed the terminated run.
  * `tenacity replay` of that run matched its history.
* Retention's first pass after the 30 s window (01:19:37) deleted the 3 runs closed
  before 01:19:07.7. It kept the run closed at 01:19:07.8.

**Checks** (`checks.txt`). `gofmt -l .` prints nothing; `go vet ./...` and
`staticcheck ./...` pass; `go test -count=1 ./...` passes in 25 packages.

**Limitations**
* Activities are not told about a cancel request; they stop when the run closes. A model
  call in flight at a cancel completes and is billed.
* The collector was a stand-in that parses OTLP/JSON, not an OpenTelemetry Collector or
  a tracing backend. The payload encoder is the existing one (E21), whose JSON shape is
  unit-tested but has still not been sent to a real backend.
* Retention and export were not run under load. Retention's effect on a large database
  (index use, transaction length) was not measured.
* Trace export is off in cluster mode, and cluster-mode retention was not run.
* GitHub Actions did not run (account billing). All checks above ran locally.

## E35 — M17: child workflows, continue-as-new, schedules · checked

* Date: 2026-11-25 04:35 – 04:55 UTC · LAPTOP-A · Go 1.27.4 · branch `m17/composition`
  (base `04d9d2e`) · ADR-0030.
* Raw output in `docs/evidence/e35/`: `checks.txt`, `unit.txt`, `go-test-1.txt`,
  `go-test-2.txt`, `store-postgres.txt`, `integration-postgres.txt`, `live-cli.txt`,
  `live-schedule.txt`, `live-replay-metrics.txt`, `browser-checks.txt`.

This entry records functional checks, not measurements.

**Server** (unit tests on 4 SQLite shards with a fake clock, `unit.txt`).
* A child whose ID hashes to another shard than its parent starts through a transfer
  task; the parent records `ChildWorkflowStarted`, then `ChildWorkflowCompleted` with the
  result, and gets a workflow task. Each transfer task is deleted after its step.
* A child ID held by an open run fails the start with `ChildWorkflowStartFailed`; the
  parent gets `ChildWorkflowFailed` and a workflow task.
* A parent that closes before its child's start is delivered: the child still starts,
  and its result is dropped without error.
* Terminating a child delivers `ChildWorkflowFailed` with status `TERMINATED`.
* Continue-as-new closes the run as `CONTINUED_AS_NEW`, starts the next run under the
  same ID in the same transaction (`ContinuedFromRunID`, input carried), and the next
  run is what `Describe` returns.
* A continue-as-new command with an unseen signal in history is refused
  (`unhandled_events`), and the run stays open on the same run ID.
* Schedules: an `every` schedule fires once per due tick; while its last run is open
  the fire counts as a skip, and missed fires collapse into one; pause stops fires;
  after unpause, trigger starts a run at once; a cron schedule with `allow` starts
  overlapping runs.
* Cluster mode: a child start fails at once with `ChildWorkflowFailed`, schedule calls
  return `bad_request`. (Continue-as-new stays within one shard; it was not run in
  cluster mode.)
* The reaper releases an expired transfer lease.

**SDK** (`unit.txt`). Child command and result, child failure as `ChildWorkflowError`, a
non-determinism error when replayed code starts a different child, continue-as-new,
`HistoryLength` and the new `Info` fields, and child spans plus the continue-as-new
root status in traces. The cron parser's next-fire cases and rejected expressions.

**Store.** The parent column, `EventsOfType`, transfer tasks and the schedules table pass
on SQLite and Postgres (`store-postgres.txt`; all 34 store tests, Postgres subtests
included). The v1-migration test now also drops the `parent` column.

**End to end** (`TestCompositionEndToEnd`; real HTTP server, 4 shards, a worker; passed
on SQLite in `go-test-*.txt` and on Postgres in `integration-postgres.txt`).
* `GreetAll` of 3 names returned the 3 greetings; each child has the parent reference;
  parent and children replay through the debugger.
* `Countdown 4` ended `COMPLETED` "liftoff" after one `CONTINUED_AS_NEW` run, which the
  list endpoint returns under that status; the final run replays.
* An `every 1s` schedule started at least 2 runs, each with the schedule ID in
  `WorkflowStarted` and an ID `hello-<fire time>`.
* `/metrics` counted 3 children started, 3 results delivered and 1 continued run.

**Live** (`live-cli.txt`, `live-schedule.txt`, `live-replay-metrics.txt`,
`browser-checks.txt`). The built binary ran as `tenacity dev` (4 shards, example worker).
* `GreetAll ["Ada","Bob","Cy"]`: 14 events, closed 16 ms after its start, with 3
  children each on its own run.
* `Countdown 7` ran as 3 runs (inputs 7, 4, 1); `start -wait` followed the chain to the
  final run's "liftoff".
* A cron schedule (`0 * * * *`) showed the next fire at 05:00 UTC; `trigger` started
  `hourly-hello-20261125T045029Z`. An `every 2s` schedule fired 6 times before it was
  paused from the console; 7 starts and 0 skips in `/metrics`.
* `tenacity replay -check` reported 14 runs with 0 divergences.
  *Correction (E36):* `-check` then fetched each run's history by workflow ID, which
  serves the latest run. So the two earlier runs of the `Countdown` chain were not
  replayed themselves; the final run was replayed in their place. Fixed in M18.
* The console showed the Schedules page, the Continued filter, child bars in the
  timeline, and Related-runs links (children, parent, previous run), with no console
  errors.
* Idle cost: the schedule and transfer loops each run one store transaction per shard
  per second, like the timer loop (266 `fire_timers` vs 266 `schedule` transactions in
  the same window).

**Checks** (`checks.txt`, `go-test-*.txt`). `gofmt -l .` prints nothing; `go vet ./...`
and `staticcheck ./...` pass; `go test -count=1 ./...` passed twice in 26 packages.

**Limitations**
* Cluster mode refuses child workflows and schedules.
* A parent that closes first abandons its children; cancelling a parent does not cancel
  them.
* Missed schedule fires collapse into one; cron is UTC only, with no seconds field.
* Transfers were not run under load, and their latency was not measured.
* GitHub Actions did not run (account billing). All checks above ran locally.

## E36 — M18: TypeScript SDK, cross-SDK conformance on recorded histories · checked

* Date: 2026-11-25 05:00 – 05:40 UTC · LAPTOP-A · Go 1.27.4 · Node v26.13.1 · branch
  `m18/typescript-sdk` (base `48a60da`) · ADR-0031.
* Raw output in `docs/evidence/e36/`: `checks.txt`, `go-test-1.txt`, `go-test-2.txt`,
  `ts-test.txt`, `tsc.txt`, `go-conformance.txt`, `fixtures.txt`, `live.txt`. The recorded
  histories themselves are `sdk-ts/test/fixtures/go.json` and `ts.json`. Worker IDs in
  them were replaced by `go-worker` and `ts-worker`, because the default ID contains the
  host name.

This entry records functional checks, not measurements.

**TypeScript unit tests** (`ts-test.txt`; `node --test "test/**/*.test.ts"`): 49 tests,
49 pass, 0 fail.
* **38 ports of the Go SDK's replay, cancel, child and version tests.** One pins the
  divergence message to be byte-identical to Go's output for the same history
  (`input_sha=1b0ed536deb3`).
* **8 worker and client tests against a fake server.** They cover:
  * the API key header, error decoding and 204 polls;
  * failover;
  * activity failure fields, including non-retryable;
  * heartbeats until a stale lease aborts the activity;
  * the start-to-close abort;
  * a workflow task's commands, non-determinism and unknown types;
  * fetching the full history when the server sends a tail;
  * shutdown.
* **3 conformance tests**, described below.

**Cross-SDK conformance** (`ts-test.txt`, `go-conformance.txt`, `fixtures.txt`).

`test/conformance/record.ts` ran 8 scenarios against a live server, once with the Go
example worker and once with the TypeScript one:
* sequence;
* fan-out;
* retries (2 failures);
* a non-retryable failure;
* 3 children;
* `Countdown 4` (continue-as-new);
* cancel;
* terminate.

It wrote every run of each workflow: 12 runs per origin, of which 8 COMPLETED, 1
CONTINUED_AS_NEW, 1 FAILED, 1 CANCELED and 1 TERMINATED. Both SDKs replayed both files:
* every whole history replays and is closed;
* each recorded workflow task, replayed from exactly the events it saw, issues the
  commands history recorded after it. That makes 32 tasks from the Go worker and 31
  from the TypeScript worker, identical under both SDKs. The comparison covers type, seq,
  name, input, timer duration, child type and ID, marker, result, and failure type and
  message.
* **Negative control.** A Greeting changed to pass `g + "?"` to its second step is
  caught on every recorded Greeting run, in both SDKs, as "activity input differs".

**Live** (`live.txt`). The example TypeScript worker served a `tenacity dev -no-worker`
server:
* `Countdown 4` ended COMPLETED "liftoff" after one CONTINUED_AS_NEW run;
* `GreetAll ["Ada","Bob","Cy"]` returned the 3 greetings through 3 child runs;
* `FanOut 5` returned 55.

`tenacity replay -check` then replayed all 7 runs with the Go code: 0 diverged or
failed.

**Bug fixed: `replay -check` and continue-as-new chains.**
* The bug: `-check` listed runs, then fetched each history by workflow ID, which serves
  the latest run.
* The fix: the server now serves any run with
  `GET /v1/workflows/{id}/history?run_id=…`, refusing a run of another workflow with
  `not_found`. `client.RunHistory` and `-check` use it.
* `TestRunHistoryServesEachRunOfAChain` (in `go-test-*.txt`) checks that each run of a
  chain gets its own history.
* The live `-check` output does not print run IDs, so the live run does not show the fix
  by itself.

**Checks** (`checks.txt`, `go-test-*.txt`, `tsc.txt`).
* `gofmt -l .` prints nothing; `go vet ./...` and `staticcheck ./...` pass.
* `go test -count=1 ./...` passed twice, with 27 packages ok.
* `examples` now includes `TestConformanceFixtures`.
* **Type check.** `tsc --noEmit -p .` (TypeScript 5.9.3, `@types/node` 24, strict,
  `noUncheckedIndexedAccess`) reports 0 errors on the first run.
  * It covers all 14 files: `src/`, `examples/` and `test/`.
  * Negative control: a test file that assigns a `Promise<RunInfo>` to a `number`
    fails with TS2322 (exit 2), and was then deleted.
  * The packages were installed with `--no-save` into the git-ignored
    `node_modules/` and removed afterwards.

**Limitations**
* The CI job that runs the TypeScript tests and the type check has not run on
  GitHub (account billing).
* **Conformance covers the example workflows only.** It does not cover:
  * a "first of several" race whose results land in one task, which resolves
    differently in each SDK (ADR-0031);
  * signals and `condition`, which are covered only by the ported unit tests.
* No sticky cache in TypeScript. Its replay cost was not measured.
* One live run per origin, on one machine.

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
* "Sharded the engine (one SQLite store per shard, hash routing, fixed shard count) and
  extended the crash harness to hard-kill the server too. Across 3 seeded runs of 500
  agent workflows with durable timers and human-approval signals (17 server kills, 255
  worker deaths), all 1,500 workflows completed with 0 duplicate, 0 missing and 0
  unauthorised side effects out of 3,000; a no-idempotency control produced 56
  duplicates." (E9, E9b)
* "Built durable timers on an indexed per-shard table; with 1M timers pending, a shard
  sustained the offered 2,000 firings/s (4/4 runs) and about 3.5k/s at saturation, with the
  same 2.7 MB heap as with none pending." (E10; say "bulk-loaded pending timers" if asked.)
* "Added weighted round-robin dispatch across tenants: a 50-workflow tenant behind a
  2,000-workflow backlog went from 14–35 s to 0.3–1.0 s median latency (31–74×), with no
  detectable throughput cost." (E11)
* "Found and fixed, via chaos runs and profiling: a lost dispatch reference when a dying
  worker's poll was cancelled (~9 s recovery outlier) and a benchmark artifact (O(n) query
  on a single-connection shard) that falsely showed timers degrading at 1M pending."
  (E9 context, E10, ADR-0008)

* "Wrote a Raft implementation as a pure state machine and a deterministic simulator
  (seeded network loss, duplication, partitions, crashes, clock skew; swarm fault profiles).
  0 safety or liveness violations over 10,000 seeds (391k crashes, 201k partitions); the
  simulator found a real election livelock, and caught 5 of 5 planted Raft bugs." (E12, E13, E15)
* "Built a replicated metadata KV on it with client sessions and wrote a linearizability
  checker (Wing & Gong with memoization). 10,000 simulated seeds, 456k client operations and
  2.3M retries: 0 linearizability violations and 116k retried requests deduplicated; with
  dedup disabled the checker flagged 789 of 1,000 seeds." (E14)
* "Added shard ownership with fencing epochs: CAS claims in the Raft-backed metadata KV and
  an epoch check inside every SQLite write transaction. Across 10,000 simulated seeds with
  random takeovers and 245k process pauses (175k writes landing after a pause), 1.08M
  writes from deposed owners were rejected and 0 safety violations occurred; disabling
  fencing let stale writes through on 608 of 1,000 seeds." (E16)
* "Found and fixed a false positive in my own Raft invariant checker by tracing a failing
  seed, then re-ran mutation testing to show the fix did not weaken it." (E17)
* "Ran the engine as a 3-node cluster (Raft-decided shard ownership, fenced writes, request
  forwarding) and extended the crash harness to hard-kill real node processes. Across 3
  seeded runs of 1,000 agent workflows (64 node kills, 570 worker deaths), all 3,000
  workflows completed with 0 duplicate and 0 missing side effects out of 5,978; all shards
  were served again within 1.4–1.5 s median (2.3 s max) of a node kill with a 1 s
  failure detector. The runs exposed two real bugs (a SQLite startup race and dropped
  requests on stale ownership), both fixed with regression tests." (E18; one machine.)
* "Added Raft log compaction and snapshot transfer, with a new Snapshot Safety check in the
  deterministic simulator: 0 violations over 10,000 seeds with 1.59M compactions and 337k
  snapshot installs; 9 of 9 planted Raft and snapshot bugs caught. Testing exposed an old
  message-storm bug (reply chains amplified by duplication; 200k+ messages in flight) that
  earlier runs had missed; bounded it and confirmed liveness on the same 10,000 seeds."
  (E20, E15)
* "Built an agent layer on the engine: LLM calls as activities with crash-safe token/dollar
  budgets (reserve before calling, settle after; rebuilt from history on replay), human
  approval over durable signals and timers, a replay debugger that doubles as a deploy gate,
  and OpenTelemetry GenAI traces derived from history. A research agent on a real model
  (OpenRouter) survived a hard kill of worker and server mid-call: the provider's own
  counter showed 14 requests for 15 recorded attempts, so no completed call was repeated, and
  the budget ledger matched the history exactly." (E21; three runs, one machine.)
* "Profiled an idle 3-node cluster burning 2.75 cores, traced it to per-read Raft entries
  and a synced write per commit advance, and cut it to 0.17 cores (0.23 → 0.13 at default
  settings) and Raft log growth 6.7× at defaults; under a 1,000-workflow load at the test timings, server CPU
  fell from 101 to 35 CPU-seconds, with crash tests still at 0 duplicates." (E19; one
  laptop, one run per configuration.)

* "Built an acceptance gate for the agent layer: 1,000 research-agent workflows per seed
  run through the real provider client against a fake OpenAI-compatible server while
  workers are hard-killed about once a second and crash themselves right after a model
  call returns. Across 3,000 runs (842 worker deaths, 34,308 billed LLM calls), every run
  completed, no model call was billed twice, the budget ledger never under-counted the
  provider, and the report was published exactly once per approval (2,400 of 2,400, 0
  for 600 rejections)." (E23; fake model, one machine.)
* "Fault-drilled the research agent on a real model by hard-killing it during planning, a
  tool call, synthesis, and the approval wait (worker and server). Every run finished
  with a cited report; each killed call left exactly one kept budget reservation; the
  provider's request counter (+71 for 70 completed and 2 killed calls) showed no
  completed call was re-sent." (E24; 6 runs, free tier, one machine.)
* "Benchmarked the engine on a laptop with fsync on every commit: 280 workflow starts/s
  from one client (p50 3.4 ms), activity dispatch p50 3.2 ms / p99 7.2 ms, a 5-step
  workflow end to end in 76 ms p50; median recovery after a worker kill 1.9–2.0 s
  (p99 4.2–4.7 s, 1 s heartbeat timeout)." (E22; one Windows laptop, SQLite
  synchronous=FULL; always quote with the hardware and durability setting.)
* "Found through benchmarking that the SDK's HTTP client kept only 2 idle connections per
  server; under concurrency this exhausted Windows' ephemeral ports (16,376 sockets in
  TIME_WAIT) and crashed the process. Fixed and confirmed with a controlled A/B (20 in
  TIME_WAIT after)." (E22)

* "Added per-shard group commit to the SQLite store (savepoint per transaction, one fsync
  per batch, failures and panics isolated to their caller). At full durability on one
  laptop, starts from 64 clients rose from 389/s to 2,299/s (p99 813 → 89 ms) and
  5-activity workflows with 32 in flight from 13.4 to 56.5/s (p99 3.8 → 0.64 s), with no
  latency cost at low load. The same crash tests passed with it on: 244 server kills
  across 3,000 workflows, 0 duplicate or missing effects out of 6,000." (E25; one laptop,
  medians of 3 interleaved runs.)

* "Instrumented the engine's commits per operation, found that 11 of the 23 fsyncs in a
  5-step workflow only recorded task leases, and committed those without fsync, safe
  across process crashes and with lease tokens that never repeat after power loss. At
  full durability on one laptop, idle end-to-end latency fell from 83 to 50 ms (p50)
  and throughput at 8 in flight rose 1.9×. The single-node crash tests passed with 383 server
  kills across 10,500 workflows and 0 duplicate or missing effects out of 21,000." (E26; one
  laptop; power loss argued and unit-tested, not exercised.)
* "Measured the cost of the shard-ownership fencing check: 20 µs of CPU per write
  transaction, under 1.5% of a durable commit." (E26)

* "Cut recovery of a hard-killed agent's in-flight model call from about 60 s to 8–9 s
  (real model, OpenRouter) by heartbeating model calls, and added streamed responses
  with a stall timeout. Under the acceptance gate (3,000 workflows, 654 worker deaths,
  337 injected provider stalls) no model call was billed twice and the budget ledger
  never under-counted the provider." (E27; drill recoveries are single runs.)

* "Added sticky workflow caches: workers keep running workflows in memory and the server
  sends only new events (3 per task instead of up to 300 for a 200-step run), with a
  lease-checked full-history fallback. With fsync removed from the path, throughput rose
  1.9× (50 steps) and 3.5× (200 steps); crash tests passed with the cache on (101 server
  kills, 0 duplicate or missing effects out of 11,000)." (E28; one laptop, medians of 3
  interleaved runs; no change at full durability, where fsync dominates.)
* "Added a Postgres storage backend (one schema and one writer connection per shard, so
  the transaction model and group commit carry over unchanged). Next to the database it
  matched or beat SQLite (starts from 16 clients 1,076/s vs 620/s). The crash tests pass
  on it, including 396 server kills and 29 SIGKILLs of Postgres itself mid-run, with 0
  duplicate or missing effects out of 18,000; killing Postgres found and fixed a bug
  where lost connections were reported as non-retryable." (E29; one laptop, Postgres in
  Docker Desktop's VM; medians of 3 interleaved runs.)
* "Packaged it for other teams: API keys with roles, TLS, a 30 MB container image, a
  docker-compose stack with Postgres, one-command local development, CI and a release
  pipeline; a starter program recovers from a killed worker in about 9 s without
  repeating finished steps." (E30; one laptop; CI and release not yet run on GitHub.)
* "Built a web console into the server (no front-end toolchain, strict CSP, the same API
  keys and roles as the CLI): live runs, a per-step timeline from the event log, model
  token usage, and approving a waiting agent run from the browser." (E31; functional checks.)
* "Added workflow versioning: code can change while agent runs are open; old runs
  finish on the old branch, new runs take the new one, and the pre-deploy replay gate
  counts the runs on each version and blocks removing a branch still in use." (E32;
  functional checks.)
* "Added Claude (official Go SDK) and OpenAI providers, a tool-calling loop in which every
  model and tool call is a durable step, and MCP servers as tools whose list is recorded
  for replay; a real model answered a multi-step arithmetic question through it." (E33;
  functional checks, one live run on a free model.)
* "Added the operations a team needs to run it: cancelling a run so the workflow can clean
  up, terminating it at once, retention of closed runs, Prometheus metrics, and each
  finished run's trace sent to an OpenTelemetry collector without ever blocking the
  server." (E34; functional checks.)
* "Added workflow composition: child workflows whose start and result cross shards
  through a durable transfer outbox with idempotent steps, continue-as-new so
  long-lived agents keep a bounded history without losing signals, and cron and
  interval schedules with an overlap policy." (E35; functional checks.)
* "Wrote a zero-dependency TypeScript SDK whose async/await workflow runtime replays the
  same histories as the Go SDK. Histories recorded from live runs of each SDK's worker
  (12 runs each: retries, failures, children, continue-as-new, cancel, terminate) replay
  task by task under both SDKs with identical commands. Recording them exposed and fixed
  a bug where the replay gate skipped earlier runs of continue-as-new chains." (E36;
  functional checks; example workflows only.)


Not yet claimable: multi-machine deployment (Postgres ran on the same laptop), timer *lag* figures,
throughput on a server-class machine or Linux, and anything about model quality.
