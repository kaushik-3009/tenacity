# ADR-0003: Side-effect guarantee — at-least-once attempts + stable idempotency keys

Status: Accepted (2026-11-17)

## The claim, precisely

> Every activity **attempt** is executed at least once until one attempt's result is durably
> recorded (or retries are exhausted). Every attempt of the same logical activity carries the
> same idempotency key `"{workflow_id}/{run_id}/{seq}"`. The **effect** is applied exactly once
> **if and only if** the effector deduplicates by that key atomically with applying the effect.
> We call this *effectively-once*, and we claim it only at that boundary.

Tenacity itself guarantees:
* **At-most-once recording**: at most one result per activity enters history (I3, enforced by
  fencing tokens and CAS).
* **Exactly-once observation by workflow code**: workflow code sees exactly one result per
  activity call, on every replay.
* **Stable keys**: the key is a pure function of history, not of the attempt or the worker.

## Why "exactly-once execution" is impossible here
A worker calls `charge(card, $10)`, the payment provider applies the charge, and the worker is
`kill -9`ed before its completion RPC reaches the server (failure F3). The server can't tell
"never ran" from "ran, result lost": both look like an expired lease. It must either retry
(risking a duplicate) or not retry (risking a lost effect). No protocol between Tenacity and a
worker fixes this, because the effect happens in a third system outside any shared transaction.
This is the Two Generals problem in its usual form. The only way to close it is for the
**effector** to remember the key.

## Decision
* Choose **retry** (at-least-once). A lost charge is silent; a deduplicated retry is safe.
* Provide the key to every activity via `activity.Info(ctx).IdempotencyKey`.
* Tool adapters fall in three classes, and the SDK makes the class explicit:
  1. **Key-native effectors** (Stripe `Idempotency-Key`, SES with message dedup, our mock):
     pass the key through. Effectively-once.
  2. **Queryable effectors** (can ask "did effect K happen?", e.g. look up an email by a
     custom header, a PR by branch name): the adapter does check-then-act. Effectively-once only
     if check+act is atomic at the effector; otherwise there is a race window, documented per
     adapter.
  3. **Opaque effectors** (no key, no query): at-least-once. The activity must be marked
     `NonIdempotent`, and then the policy is `MaxAttempts=1` by default and failures surface to
     workflow code (and to a human, via approval) instead of retrying automatically. **We
     never claim zero duplicates for this class.**
* The M2 acceptance test uses a mock effector of class 1 whose ledger is the source of truth
  for "duplicate side effects = 0". The report names this assumption.

## Why not two-phase commit / outbox?
* **Outbox** (record intent in our DB, a relay sends it) moves the problem to the relay, which
  has the same gap with the external system. It helps when the effector is *our own database*;
  for that case, a later `LocalTransactionActivity` could commit the effect and the result in the
  same SQLite transaction. That would be true exactly-once, but only for effects inside our store.
* **2PC/XA** with external SaaS APIs doesn't exist.

## Interview one-liner
"Delivery is at-least-once; execution of the effect is exactly-once only where the effector
deduplicates by our key. We make that boundary explicit in the type system and test the
crash window between effect and record directly."
