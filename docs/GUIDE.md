# Tenacity guide

How workflow code uses Tenacity. To install, run and build it, see
[CONTRIBUTING.md](../CONTRIBUTING.md). The TypeScript API is in
[sdk-ts/README.md](../sdk-ts/README.md).

## Writing a workflow

```go
func Greeting(ctx workflow.Context, name string) (string, error) {
	var g string
	if err := workflow.ExecuteActivity(ctx, "Greet", name).Get(ctx, &g); err != nil {
		return "", err
	}
	return g, nil
}

w := worker.New(client.New("http://127.0.0.1:7233"), worker.Options{TaskQueue: "default"})
worker.RegisterWorkflow(w, "Greeting", Greeting)
worker.RegisterActivity(w, "Greet", func(ctx context.Context, name string) (string, error) {
	key := activity.GetInfo(ctx).IdempotencyKey // same on every retry; pass it to side-effecting APIs
	_ = key
	return "Hello, " + name, nil
})
_ = w.Run(ctx)
```

Rules for workflow code: use `workflow.Go`, `workflow.NewFuture` and `workflow.Now` instead
of `go`, channels and `time.Now`, and do all I/O in activities. If replayed code diverges
from history, the workflow task fails with a diff and the run stays blocked (never silently
corrupted):

```
non-determinism in run b8bf98... at workflow task 1, seq=1: activity name differs
  history : ActivityScheduled seq=1 name="StepV1" input_sha=74234e98afe7  (event 3)
  replayed: ActivityScheduled seq=1 name="StepV2" input_sha=74234e98afe7
```

## Timers, signals, human approval

```go
// Wait up to 3 days for a human; the wait survives worker and server restarts.
ch := workflow.GetSignalChannel(ctx, "approve")
approved, err := workflow.AwaitWithTimeout(ctx, 72*time.Hour, func() bool { return ch.Len() > 0 })
```

```bash
tenacity signal <workflow-id> -name approve -input '"ada"'
```

## Changing workflow code while runs are open

Wrap the change in `workflow.GetVersion` ([ADR-0027](ADR/0027-workflow-versioning.md)).
Runs that already passed this point on the old code replay as `DefaultVersion`; every
other run records version 1 and takes the new branch:

```go
if workflow.GetVersion(ctx, "add-review", workflow.DefaultVersion, 1) == 1 {
	if err := workflow.ExecuteActivity(ctx, "Review", draft).Get(ctx, &draft); err != nil {
		return "", err
	}
}
```

Before each deploy, replay runs against the new binary (`replay -check`, add
`-status RUNNING` for open runs only). It fails on any run the new code cannot replay and
counts the runs on each version (output from the integration test, E32):

```
OK                  new-1                    Doc
OK                  old-2                    Doc
OK                  old-1                    Doc
versions in use (runs that reached each change):
  review                       default: 2, 1: 1
3 runs replayed, 0 diverged or failed
```

When no running run is on `default`, raise the minimum to 1 and delete the old branch
(keep the `GetVersion` call). A run whose version the deployed code no longer supports is
not failed: its task fails as `UnsupportedVersion` and it waits, unchanged, for a worker
that supports it.

## Child workflows, continue-as-new and schedules

Sub-agents run as **child workflows**: each has its own history, retries, trace and
console page, and its result comes back as a Future
([ADR-0030](ADR/0030-composition.md)). Children can live
on any shard; durable transfer tasks carry the start and the result across.

```go
func GreetAll(ctx workflow.Context, names []string) ([]string, error) {
	futures := make([]workflow.Future, len(names))
	for i, n := range names {
		futures[i] = workflow.ExecuteChildWorkflow(ctx, "Greeting", n)
	}
	out := make([]string, len(names))
	for i, f := range futures {
		if err := f.Get(ctx, &out[i]); err != nil { // *workflow.ChildWorkflowError
			return nil, err
		}
	}
	return out, nil
}
```

A long-lived agent keeps its history short with **continue-as-new**: the run closes as
`CONTINUED_AS_NEW` and a fresh run with the same workflow ID starts from the given input,
in one transaction. Signals that arrive meanwhile are not lost.

```go
if workflow.HistoryLength(ctx) > 1000 {
	return "", workflow.NewContinueAsNewError(ctx, state)
}
```

Any run of a chain, including the earlier ones, can be fetched with
`GET /v1/workflows/{id}/history?run_id=…`, and `tenacity replay -check` replays each
listed run's own history.

**Schedules** start a workflow on a cron expression (UTC) or a fixed interval. By default
a fire is skipped while the previous run is still open:

```bash
tenacity schedule create -id digest -type Greeting -input '"team"' -cron "0 9 * * 1-5"
tenacity schedule list
tenacity schedule trigger digest     # fire now
tenacity schedule pause digest
```

Each fire starts `digest-<fire time>` (for example `digest-20261125T090000Z`), so a
retried fire never starts two runs.

## Cancel and terminate

Stop a run in one of two ways ([ADR-0029](ADR/0029-operations.md)):

```bash
tenacity cancel    research-42 -reason "user closed the tab"   # the workflow decides how to stop
tenacity terminate research-42 -reason "runaway loop"          # closed now; its code does not run again
```

A cancel wakes the workflow's blocking calls with `workflow.ErrCanceled`. Clean-up steps
run on `workflow.WithoutCancel(ctx)`. A workflow that returns the error closes as
`CANCELED`:

```go
if err := workflow.Sleep(ctx, time.Hour); errors.Is(err, workflow.ErrCanceled) {
	clean := workflow.WithoutCancel(ctx)
	_ = workflow.ExecuteActivity(clean, "ReleaseHold", id).Get(clean, nil)
	return "", err
}
```

Terminate is the hard stop: the run closes as `TERMINATED` without running workflow code,
and activities that heartbeat are cancelled.

## Agents: models, budgets, tools and MCP

`sdk/agent` runs LLM calls as activities, with token and dollar budgets that survive
crashes. A budget reserves before each call and settles after it, and keeps the
reservation when a crash makes the outcome unknown
([ADR-0017](ADR/0017-agent-layer.md)). Model calls stream and heartbeat
([ADR-0022](ADR/0022-streaming-and-llm-heartbeats.md)): a killed worker's call is retried
after `-llm-heartbeat` (10 s), and a call whose stream goes quiet is aborted after
`-stall-timeout` (30 s). Traces are computed from history
([ADR-0018](ADR/0018-traces-from-history.md)).

Providers: `anthropic.Provider` (Claude, on the official Go SDK), `openai.New`, and
`openrouter.Provider`. `agent.RunTools` is the tool-calling loop as durable steps. Each
model call and each tool call is recorded, so a crash resumes the loop without repeating
finished calls. Tools come from Go functions or from MCP servers
([ADR-0028](ADR/0028-providers-tool-loop-and-mcp.md)):

```go
// worker
agent.RegisterLLM(w, &anthropic.Provider{Stream: true})          // ANTHROPIC_API_KEY
agent.RegisterTool(w, "calculate", calculate)                     // func(ctx, In) (string, error)
mcp.Register(w, &mcp.Server{Name: "files", Command: "npx", Args: []string{"-y", "@modelcontextprotocol/server-filesystem", "."}})

// workflow
tools, err := mcp.Tools(ctx, "files")                             // recorded: replay never calls the server
tools = append(tools, agent.Tool{Spec: calculatorSpec}, agent.Tool{Spec: paySpec, RequireApproval: true})
res, err := agent.RunTools(ctx, budget, agent.LLMRequest{Model: "claude-opus-5-5", MaxTokens: 4000,
	Messages: []agent.Message{{Role: "user", Content: question}}}, tools, agent.LoopOptions{})
```

`examples/research` is a research agent built on it, and `examples/toolagent` a tool-using
agent.

## Web console

Open the server in a browser (`http://127.0.0.1:7233/`). The console comes with the binary
and uses the same API and keys as the CLI ([ADR-0026](ADR/0026-web-console.md)):

* **Runs:** filter by status, search, live updates.
* **Run page:** a timeline of every step with retries and failures, the full event log,
  token usage of model calls, the result, and links to the parent, children and
  continued runs.
* **Approvals:** runs waiting for a human say so; approve or reject with a note.
* **Stop a run:** cancel or terminate.
* **Schedules**, and **System** (admin key): shards, commits, sticky caches, leased tasks.
