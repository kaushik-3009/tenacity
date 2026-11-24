# ADR-0026: A web console served by the server, built on the public API

Status: Accepted (2026-11-24)

## Context
Everything an operator could see or do went through the CLI: `list`, `history`, `replay`,
`approvals`, `approve`. That works for the person who wrote the agent. It does not work
for the person who has to approve a publish step at 9 p.m., or for anyone asking "why is
this run stuck?" A run's history already holds everything needed to answer: when each step
ran, how many attempts it took, what the model was paid for, which human decision it is
waiting on.

## Decision
1. **Static files embedded in the server binary** (`internal/server/console`, `go:embed`),
   served at `/ui/`; `/` redirects there. No build step and no Node toolchain: plain
   HTML, CSS and one JavaScript file. The console ships and versions with the server, so
   it can never call an API the server does not have.
2. **It is just another API client.** Every view is built from the existing `/v1`
   endpoints (`list`, `describe`, `history`, `signal`, `start`, `admin/*`). The console
   adds no server endpoint and no server-side state. Whatever the console shows, the CLI
   and SDK can get the same way.
3. **Derived in the browser, from history.** The timeline (per-activity bars, failed
   attempts, timers, signals), model usage (token counts from `agent.llm` results) and
   pending approvals (`agent.approval.requested` without a matching `approval/<id>`
   signal) are computed from the event log. This mirrors `agent.PendingApprovals` and
   `agent.Annotate` in Go.
4. **Same keys as everything else** (ADR-0025). The static files need no key: they
   contain no data. The viewer pastes a key once per tab; it lives in `sessionStorage`
   and is sent as `Authorization: Bearer` to the same origin only. Roles apply as for
   any client: a `client` key can read runs, approve and signal; the System page needs
   `admin`. On 401 the console asks for a key and stops polling.
5. **Locked down by headers.** A strict Content-Security-Policy (`default-src 'self'`,
   no inline script, `frame-ancestors 'none'`), `X-Frame-Options: DENY`,
   `nosniff`, `no-referrer`. Server data is always inserted as text (`textContent`),
   never as HTML; a test fails if `app.js` uses an HTML sink.

## Consequences
* An approval or signal sent from the console is an ordinary signal, recorded in history
  (`by: "console"` in the decision).
* The console polls (2–3 s). That is fine for a team; a busy server with many open tabs
  would want a streaming endpoint.
* Approval detection knows the `sdk/agent` conventions. Workflows that wait on their own
  signals still show them in the timeline and event log, and the generic signal form
  can answer them.
* The timeline uses linear time, so one long wait (a 24 h approval timer) squeezes the
  rest into a sliver; hovering still gives each step's duration.
* No cancel or terminate button: the server has no such API yet (M16).
* A key pasted into a shared browser stays until the tab closes or "Forget key".

## Alternatives
* **A separate single-page app (React, Vite).** Nicer to develop at scale, but it needs a
  Node toolchain in the build, a second deployable, and CORS. Not worth it for a handful
  of views.
* **Server-rendered HTML pages.** Would put HTML templating and session handling into the
  server and duplicate the API's authorization. Building on the API keeps one access
  path.
* **Cookie sessions.** They would need a login flow and CSRF protection; bearer keys from
  session storage are never sent to another site.
