// Package agent is the agent layer on top of workflows: LLM calls as
// activities, durable token/dollar budgets and human approval (ADR-0017).
//
// Everything here is ordinary workflow code. A Budget lives in workflow
// memory and changes only at deterministic points (reserve before an LLM
// activity is scheduled, settle when its result is delivered), so replaying
// the history rebuilds it exactly after any crash. No state is stored
// outside the history.
package agent

import (
	"fmt"
	"math"
)

// Amount is a quantity of tokens and money. Money is in micro-dollars
// (1e-6 USD) so all arithmetic is exact and deterministic.
type Amount struct {
	Tokens   int64 `json:"tokens"`
	MicroUSD int64 `json:"micro_usd"`
}

func (a Amount) add(b Amount) Amount { return Amount{a.Tokens + b.Tokens, a.MicroUSD + b.MicroUSD} }
func (a Amount) sub(b Amount) Amount { return Amount{a.Tokens - b.Tokens, a.MicroUSD - b.MicroUSD} }

// USD formats the money part, e.g. "$0.012345".
func (a Amount) USD() string { return fmt.Sprintf("$%.6f", float64(a.MicroUSD)/1e6) }

// Limits caps a budget. A zero field means no limit on that dimension.
type Limits struct {
	Tokens   int64 `json:"tokens,omitempty"`
	MicroUSD int64 `json:"micro_usd,omitempty"`
}

// Price is a model's price in micro-dollars per million tokens
// ($3 / MTok = 3_000_000).
type Price struct {
	InputPerMTok  int64 `json:"input_per_mtok"`
	OutputPerMTok int64 `json:"output_per_mtok"`
}

// Usage is what a provider reports for one call.
type Usage struct {
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
}

// Ledger entry kinds.
const (
	EntryReserve = "reserve"
	EntrySettle  = "settle"  // actual usage replaced the reservation
	EntryRelease = "release" // provider reported the call was not billed
	EntryKeep    = "keep"    // outcome unknown: the reservation is counted as spent
	EntryRaise   = "raise"
)

// Entry is one change to a budget, in the order it happened.
type Entry struct {
	Kind   string `json:"kind"`
	Ref    string `json:"ref"`
	Amount Amount `json:"amount"`
	Usage  *Usage `json:"usage,omitempty"`
}

// Budget tracks spend against limits for one workflow run. Use it only from
// workflow code (it is not safe for real goroutines; workflow coroutines are
// cooperative, so it needs no lock).
type Budget struct {
	limits   Limits
	prices   map[string]Price
	spent    Amount
	reserved Amount
	open     map[int64]Amount
	nextID   int64
	ledger   []Entry
}

// NewBudget returns a budget with the given limits and per-model prices.
// Prices are needed only for models used under a dollar limit.
func NewBudget(l Limits, prices map[string]Price) *Budget {
	return &Budget{limits: l, prices: prices, open: map[int64]Amount{}}
}

// Limits returns the current limits.
func (b *Budget) Limits() Limits { return b.limits }

// Spent is settled and kept spend.
func (b *Budget) Spent() Amount { return b.spent }

// Reserved is held by calls that have not finished.
func (b *Budget) Reserved() Amount { return b.reserved }

// Ledger returns a copy of every change so far.
func (b *Budget) Ledger() []Entry { return append([]Entry(nil), b.ledger...) }

// Remaining is limit - spent - reserved per dimension; math.MaxInt64 where
// there is no limit.
func (b *Budget) Remaining() Amount {
	rem := func(limit, used int64) int64 {
		if limit == 0 {
			return math.MaxInt64
		}
		return limit - used
	}
	used := b.spent.add(b.reserved)
	return Amount{rem(b.limits.Tokens, used.Tokens), rem(b.limits.MicroUSD, used.MicroUSD)}
}

// Raise adds to the limits (e.g. after a human approved more spend). A zero
// field leaves that dimension unchanged; an unlimited dimension stays
// unlimited.
func (b *Budget) Raise(by Limits) {
	if b.limits.Tokens != 0 {
		b.limits.Tokens += by.Tokens
	}
	if b.limits.MicroUSD != 0 {
		b.limits.MicroUSD += by.MicroUSD
	}
	b.ledger = append(b.ledger, Entry{Kind: EntryRaise, Amount: Amount(by)})
}

// Cost prices usage for model, rounding money up. It fails if the budget has
// a dollar limit and model has no price.
func (b *Budget) Cost(model string, u Usage) (Amount, error) {
	a := Amount{Tokens: u.InputTokens + u.OutputTokens}
	p, ok := b.prices[model]
	if !ok {
		if b.limits.MicroUSD != 0 {
			return Amount{}, fmt.Errorf("agent: no price for model %q under a dollar limit", model)
		}
		return a, nil
	}
	a.MicroUSD = ceilDiv(u.InputTokens*p.InputPerMTok, 1_000_000) + ceilDiv(u.OutputTokens*p.OutputPerMTok, 1_000_000)
	return a, nil
}

func ceilDiv(a, b int64) int64 { return (a + b - 1) / b }

// BudgetExceededError is returned when a reservation does not fit. Nothing
// was sent to the provider.
type BudgetExceededError struct {
	Ref       string
	Need      Amount
	Remaining Amount
	Limits    Limits
}

func (e *BudgetExceededError) Error() string {
	return fmt.Sprintf("agent: budget exceeded for %s: need %d tokens / %s, remaining %d tokens / %s",
		e.Ref, e.Need.Tokens, e.Need.USD(), clampRem(e.Remaining.Tokens), Amount{MicroUSD: clampRem(e.Remaining.MicroUSD)}.USD())
}

func clampRem(v int64) int64 {
	if v == math.MaxInt64 {
		return -1
	}
	return v
}

// Reservation is an amount held until the call it covers finishes. Exactly
// one of Settle, Release or Keep must be called.
type Reservation struct {
	b   *Budget
	id  int64
	ref string
}

// Reserve holds a for the call named ref, or returns *BudgetExceededError.
func (b *Budget) Reserve(ref string, a Amount) (*Reservation, error) {
	rem := b.Remaining()
	if a.Tokens > rem.Tokens || a.MicroUSD > rem.MicroUSD {
		return nil, &BudgetExceededError{Ref: ref, Need: a, Remaining: rem, Limits: b.limits}
	}
	b.nextID++
	b.open[b.nextID] = a
	b.reserved = b.reserved.add(a)
	b.ledger = append(b.ledger, Entry{Kind: EntryReserve, Ref: ref, Amount: a})
	return &Reservation{b: b, id: b.nextID, ref: ref}, nil
}

func (r *Reservation) close(kind string, spend Amount, u *Usage) {
	held, ok := r.b.open[r.id]
	if !ok {
		panic(fmt.Sprintf("agent: reservation %s closed twice", r.ref))
	}
	delete(r.b.open, r.id)
	r.b.reserved = r.b.reserved.sub(held)
	r.b.spent = r.b.spent.add(spend)
	r.b.ledger = append(r.b.ledger, Entry{Kind: kind, Ref: r.ref, Amount: spend, Usage: u})
}

// Settle replaces the reservation with the actual cost (which may exceed it
// if the provider overran its own limits).
func (r *Reservation) Settle(actual Amount, u *Usage) { r.close(EntrySettle, actual, u) }

// Release drops the reservation: the call is known not to have cost anything.
func (r *Reservation) Release() { r.close(EntryRelease, Amount{}, nil) }

// Keep counts the whole reservation as spent: the outcome is unknown, so the
// upper bound is charged.
func (r *Reservation) Keep() {
	r.close(EntryKeep, r.b.open[r.id], nil)
}
