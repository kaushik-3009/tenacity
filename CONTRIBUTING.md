# Running and developing Tenacity

Everything needed to run, build, test and change Tenacity. What the API looks like from
workflow code is in [docs/GUIDE.md](docs/GUIDE.md).

## Run it

One process, nothing to configure: a local server and a worker with the example workflows.

```bash
go install github.com/kaushik-3009/tenacity/cmd/tenacity@latest   # or a binary from Releases (*)
tenacity dev                                        # terminal 1
tenacity start -type Greeting -input '"Ada"' -wait  # terminal 2
```

(*) While the repository is private, `go install` needs `GOPRIVATE=github.com/kaushik-3009/*`
and git access to it.

The web console is at `http://127.0.0.1:7233/`.

Your own code: copy [`examples/starter`](examples/starter/main.go), the smallest complete
program (one workflow, two activities, a worker, a client):

```bash
tenacity dev -no-worker                 # terminal 1: server only
go run ./examples/starter worker        # terminal 2: kill it mid-step and start it again
go run ./examples/starter start Ada     # terminal 3
```

A TypeScript worker instead (Node 23.6 or newer, no install step):

```bash
tenacity dev -no-worker
node sdk-ts/examples/worker.ts           # serves the example workflows, like the Go worker
```

With Docker, Postgres included:

```bash
docker compose up -d
tenacity start -type Greeting -input '"Ada"' -wait
```

## Build from source

```bash
go build -o bin/tenacity ./cmd/tenacity
./bin/tenacity server -data-dir tenacity-data -shards 4   # terminal 1 (shard count fixed at creation)
./bin/tenacity worker                                     # terminal 2
./bin/tenacity start -type Greeting -input '"Ada"' -wait
./bin/tenacity start -type Flaky -id f1 -input '{"fail_times":2}' -wait
./bin/tenacity history f1
./bin/tenacity list
```

### Server tuning

* **Group commit** ([ADR-0020](docs/ADR/0020-group-commit.md)) batches concurrent commits
  on each shard into one fsync; `-group-commit=false` turns it off. On one disk, fewer
  shards give bigger batches: 2 shards beat 8 in E25.
* **Relaxed lease commits** ([ADR-0021](docs/ADR/0021-relaxed-lease-commits.md)): leases
  and heartbeats commit without fsync. They survive process crashes but not power loss,
  which only means a task is leased again; `-relaxed-leases=false` turns that off.
* **Sticky caches** ([ADR-0023](docs/ADR/0023-sticky-workflow-caches.md)): workers keep
  running workflows in memory between tasks, and the server sends only new events.
  `worker.Options.StickyCacheSize` sets the size (default 1,000 runs; negative turns it
  off). A cached run keeps the code it started with until the worker restarts, so deploy
  by restarting workers.
* **`-retention 720h`** deletes closed runs 30 days after they close. Open runs are never
  deleted. The default keeps everything.
* **`GET /metrics`** is in the Prometheus format: runs started and closed by status, tasks
  dispatched, activity attempts by outcome, expired leases, the dispatch-latency
  histogram, store transactions and pending timers.
* **`-otlp-endpoint http://otel-collector:4318/v1/traces`** sends each run's trace to an
  OpenTelemetry collector when the run closes. The standard `OTEL_EXPORTER_OTLP_*`
  variables work. If the collector falls behind, traces are dropped and counted.

## Run it for a team

The server refuses to listen beyond loopback without API keys
([ADR-0025](docs/ADR/0025-api-keys-tls-and-packaging.md)):

```bash
tenacity keygen -name ci -role client   > ci.key   # the hash line goes to stderr: add it to keys.txt
tenacity keygen -name w1 -role worker   > w1.key
tenacity server -addr 0.0.0.0:7233 -auth-keys keys.txt -tls-cert cert.pem -tls-key key.pem
TENACITY_API_KEY=$(cat w1.key) tenacity worker -server https://tenacity.internal:7233
```

* Roles: `client` starts, signals, approves and reads runs; `worker` polls and completes
  tasks; `admin` can do everything, including the console's System page.
* Keys are only ever read from `$TENACITY_API_KEY`, never from a flag. With
  `-auth-keys`, the console asks for a key once per tab.
* For a private CA, point `$TENACITY_CA_FILE` at its certificate.
* Cluster mode does not support keys or TLS yet; run its nodes on a private network.

## Postgres

The server can keep its shards in Postgres instead of SQLite files: one schema per shard,
one writer connection per shard ([ADR-0024](docs/ADR/0024-postgres-backend.md)). The
connection string is read from `-postgres` or `$TENACITY_POSTGRES` and is never logged.

```bash
scripts/pg-dev.sh                                  # local Postgres 17 in Docker, 127.0.0.1:55432
export TENACITY_POSTGRES='postgres://tenacity@127.0.0.1:55432/tenacity?sslmode=disable'
./bin/tenacity server -shards 4 -pg-namespace dev   # tables in schemas dev_s0000..dev_s0003
./bin/chaos -workflows 500 -server-kill-every 5s     # -postgres defaults to $TENACITY_POSTGRES
TENACITY_TEST_POSTGRES="$TENACITY_POSTGRES" go test ./internal/store
TENACITY_TEST_POSTGRES="$TENACITY_POSTGRES" TENACITY_TEST_BACKEND=postgres go test ./test/integration
```

Cluster mode runs on SQLite only for now.

## Cluster mode

Several server processes can serve one data directory. Shard ownership is decided through
a Raft group the nodes run among themselves; every shard write is fenced by an epoch, and
a dead node's shards move to the survivors
([ADR-0013](docs/ADR/0013-shard-ownership-fencing-epochs.md),
[ADR-0014](docs/ADR/0014-cluster-mode-shared-storage.md)). One machine and shared storage
only; no child workflows or schedules yet.

```bash
P=1=127.0.0.1:7201,2=127.0.0.1:7202,3=127.0.0.1:7203
./bin/tenacity server -node-id 1 -peers $P -data-dir data -shards 4   # likewise -node-id 2, 3
./bin/tenacity worker -server http://127.0.0.1:7201,http://127.0.0.1:7202,http://127.0.0.1:7203
TENACITY_SERVER=http://127.0.0.1:7202 ./bin/tenacity start -type Greeting -input '"Ada"' -wait
```

## Checks

Run each separately:

```bash
gofmt -l .
go vet ./...
staticcheck ./...
go test -count=1 ./internal/... ./sdk/...                  # unit
go test -count=1 ./test/integration/...                    # HTTP end-to-end
go test -count=1 ./test/property/ -rapid.checks=2000 -rapid.seed=20261117   # property, ~70s
go test -count=1 ./test/chaos/                             # crash harness + negative control, ~30s
go test -run '^$' -bench . -benchmem -count=5 ./sdk/workflow/ ./internal/server/
(cd sdk-ts && node --test "test/**/*.test.ts")              # TypeScript SDK, Node >= 23.6
(cd sdk-ts && npm run typecheck)                            # needs typescript and @types/node
```

## Crash tests and benchmarks

The crash harness starts 500 agent workflows on 4 shards, kills one of 4 workers about
every second, hard-kills the server about every 5 s, and fires crash hooks (including after
a side effect but before its result is recorded). It then checks that every workflow
completed, every side effect was applied exactly once, and every history passes the
invariant and replay checks:

```bash
go build -o bin/chaos ./cmd/chaos
./bin/chaos -workflows 500 -workers 4 -kill-every 1s -server-kill-every 5s -sleep-max 2s -approval-timeout 60s -seed 1
./bin/chaos ... -no-dedup                                      # negative control: must FAIL
./bin/chaos -cluster-nodes 3 -server-kill-every 3s -server-down 2s ...   # kill real cluster nodes
./bin/tenacity verify -data-dir <dir>/data -quiescent          # re-check any data dir offline
```

Agent layer, the acceptance gate and engine benchmarks:

```bash
./bin/research-agent worker -fake                     # or with $OPENROUTER_API_KEY for a real model
./bin/research-agent run -q "How does Raft handle leader failure?" -model fake -micro-usd 0 -wait
./bin/tenacity approve <id> -id publish               # the run waits for this
./bin/research-agent replay <id>                      # replay debugger; -check as a deploy gate
./bin/tenacity trace <id>                             # span tree / OTLP JSON
./bin/bench -scenario all -out bench.json                                    # engine benchmarks (E22)
./bin/agentgate -workflows 1000 -workers 4 -kill-every 1s -seed 1            # acceptance gate (E23), 0 model calls
./bin/research-agent drill -fake -phase synth -q "..." -dir /tmp/drill       # phased kill (E24 used a real model)
go run ./examples/toolagent worker                    # or -provider openai|openrouter -model ID
go run ./examples/toolagent ask "What is 17.5% of 2,340, plus 3 to the power of 7?"
```

Simulation and other benchmarks:

```bash
go run ./cmd/raftsim -seeds 1000          # add -kv or -own for the KV and ownership layers
go run ./cmd/fairbench                    # tenant fairness, FIFO vs fair
go run ./cmd/timerbench -pending 1000000  # timer firing with 1M pending
```

## Rules for changes

* Branch first; never commit on `main`.
* Every measured number goes in [docs/EVIDENCE.md](docs/EVIDENCE.md) with its date,
  commit, hardware, command and results, and the raw output under `docs/evidence/eNN/`.
  Never round a number up or report a check that did not run.
* A significant tradeoff gets an ADR in [docs/ADR/](docs/ADR/).
* Never log or commit secrets: API keys come from environment variables, and the
  Postgres connection string is never logged.
* The product page lives in `site/`: edit `site/src/page.html`, then run
  `sh site/build.sh` to regenerate `site/public/index.html`.

## Layout

| Path | What |
|---|---|
| `api/` | wire types: events, commands, requests |
| `internal/store/` | `Store` interface; SQLite (pure Go, one file per shard) and Postgres (one schema per shard) |
| `internal/server/` | history service, leases, retries, reaper, timer loops, signals, cancel and terminate, child workflows and transfers, schedules, retention, metrics, trace export, HTTP, API keys |
| `internal/schedule/` | cron parser and next-fire calculation |
| `internal/server/console/` | the web console (HTML, CSS, JS embedded in the binary) |
| `internal/matching/` | in-memory dispatch index, weighted round-robin across tenants |
| `internal/verify/` | offline invariant checker (`tenacity verify`) |
| `internal/effector/`, `internal/chaosapp/`, `cmd/chaos/` | mock side-effect ledger, chaos workflow, crash harness |
| `cmd/fairbench/`, `cmd/timerbench/`, `cmd/bench/` | fairness, timer and engine benchmarks |
| `sdk/agent/`, `sdk/agent/openrouter/` | LLM activities, budgets, approval, tool loop, trace enrichment; OpenAI-compatible provider |
| `sdk/agent/anthropic/`, `sdk/agent/openai/`, `sdk/agent/mcp/` | Claude on the Messages API, OpenAI, MCP servers as tools |
| `sdk/debugger/`, `sdk/tracing/` | replay debugger, OpenTelemetry traces from history |
| `examples/research/`, `cmd/research-agent/` | research agent demo; `drill` fault drills |
| `cmd/agentgate/` | 1,000-workflow agent acceptance gate |
| `internal/raft/`, `internal/raftsim/`, `cmd/raftsim/` | Raft as a pure state machine; deterministic simulator and swarm runner |
| `internal/kv/`, `internal/kvsim/`, `internal/linz/` | metadata KV with client sessions; simulated workload; linearizability checker |
| `internal/ownership/`, `internal/meta/`, `internal/cluster/` | shard ownership (CAS + fencing epochs) and its controller; real Raft node over HTTP; one cluster node wired together |
| `sdk/workflow/` | coroutine dispatcher, replay engine, non-determinism detection |
| `sdk/worker/`, `sdk/activity/`, `sdk/client/` | worker runtime, activity API, HTTP client |
| `sdk-ts/` | TypeScript SDK: client, worker, workflow replay, example twins, conformance fixtures (`sdk-ts/test/fixtures/`) |
| `cmd/tenacity/` | CLI |
| `examples/`, `examples/starter/` | demo workflows; the smallest program to copy; `conformance_test.go` replays the TypeScript-recorded histories |
| `Dockerfile`, `docker-compose.yml`, `.github/workflows/` | image, local stack with Postgres, CI and releases |
| `site/` | the product page with the live crash demo (static HTML, deployed by Vercel from `site/public/`) |
| `test/integration/`, `test/property/`, `test/chaos/` | end-to-end, property-based and crash tests |
