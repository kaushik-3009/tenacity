package agent

import (
	"errors"
	"math"
	"testing"

	"pgregory.net/rapid"
)

var testPrices = map[string]Price{"m": {InputPerMTok: 3_000_000, OutputPerMTok: 15_000_000}}

func TestReserveSettleReleaseKeep(t *testing.T) {
	b := NewBudget(Limits{Tokens: 1000, MicroUSD: 10_000}, testPrices)
	r1, err := b.Reserve("a", Amount{400, 4000})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := b.Reserve("b", Amount{400, 4000})
	if err != nil {
		t.Fatal(err)
	}
	// Both held: a third does not fit on tokens.
	var be *BudgetExceededError
	if _, err := b.Reserve("c", Amount{300, 1}); !errors.As(err, &be) || be.Remaining.Tokens != 200 {
		t.Fatalf("want exceeded with 200 tokens left, got %v", err)
	}
	r1.Settle(Amount{100, 500}, &Usage{InputTokens: 60, OutputTokens: 40})
	r2.Release()
	if b.Spent() != (Amount{100, 500}) || b.Reserved() != (Amount{}) {
		t.Fatalf("spent=%+v reserved=%+v", b.Spent(), b.Reserved())
	}
	r3, err := b.Reserve("c", Amount{300, 1000})
	if err != nil {
		t.Fatal(err)
	}
	r3.Keep()
	if b.Spent() != (Amount{400, 1500}) || b.Remaining() != (Amount{600, 8500}) {
		t.Fatalf("spent=%+v remaining=%+v", b.Spent(), b.Remaining())
	}
	kinds := ""
	for _, e := range b.Ledger() {
		kinds += e.Kind + " "
	}
	if kinds != "reserve reserve settle release reserve keep " {
		t.Fatalf("ledger kinds = %q", kinds)
	}
}

func TestCloseTwicePanics(t *testing.T) {
	b := NewBudget(Limits{}, nil)
	r, _ := b.Reserve("a", Amount{1, 1})
	r.Release()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	r.Keep()
}

func TestUnlimitedAndRaise(t *testing.T) {
	b := NewBudget(Limits{MicroUSD: 100}, testPrices)
	if b.Remaining().Tokens != math.MaxInt64 {
		t.Fatal("tokens should be unlimited")
	}
	if _, err := b.Reserve("a", Amount{1 << 40, 101}); err == nil {
		t.Fatal("dollar limit not enforced")
	}
	b.Raise(Limits{Tokens: 5, MicroUSD: 1})
	if b.Limits() != (Limits{MicroUSD: 101}) {
		t.Fatalf("limits = %+v (tokens must stay unlimited)", b.Limits())
	}
	if _, err := b.Reserve("a", Amount{1 << 40, 101}); err != nil {
		t.Fatal(err)
	}
}

func TestCostRoundsUpAndNeedsPrice(t *testing.T) {
	b := NewBudget(Limits{MicroUSD: 1}, testPrices)
	// 1 input token at $3/MTok = 3 micro-dollars; 1 output = 15.
	a, err := b.Cost("m", Usage{InputTokens: 1, OutputTokens: 1})
	if err != nil || a != (Amount{2, 18}) {
		t.Fatalf("cost = %+v, %v", a, err)
	}
	// 1 token at $0.5/MTok = 0.5 micro-dollars, rounded up to 1.
	b.prices["cheap"] = Price{InputPerMTok: 500_000}
	if a, _ := b.Cost("cheap", Usage{InputTokens: 1}); a.MicroUSD != 1 {
		t.Fatalf("cost = %+v", a)
	}
	if _, err := b.Cost("unknown", Usage{InputTokens: 1}); err == nil {
		t.Fatal("unknown model under a dollar limit must fail")
	}
	if _, err := NewBudget(Limits{Tokens: 10}, nil).Cost("unknown", Usage{InputTokens: 1}); err != nil {
		t.Fatalf("token-only budget needs no price: %v", err)
	}
}

func TestEstimateCoversText(t *testing.T) {
	req := LLMRequest{System: "be brief", Messages: []Message{
		{Role: "user", Content: "hello"},
		{Role: "assistant", ToolCalls: []ToolCall{{ID: "1", Name: "search", Input: []byte(`{"q":"x"}`)}}},
		{Role: "user", ToolResults: []ToolResult{{CallID: "1", Content: "result text"}}},
	}}
	textBytes := int64(len("be brief") + len("hello") + len(`{"q":"x"}`) + len("result text"))
	if got := EstimateInputTokens(req); got < textBytes+requestOverheadTokens {
		t.Fatalf("estimate %d below text bytes %d + overhead", got, textBytes)
	}
}

// Property: under any interleaving of reserve/settle/release/keep where
// settled cost never exceeds the reservation, spent + reserved stays within
// the limits, and the ledger accounts for all spend.
func TestBudgetNeverOvercommits(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		lim := Limits{Tokens: rapid.Int64Range(1, 10_000).Draw(t, "tok"), MicroUSD: rapid.Int64Range(1, 10_000).Draw(t, "usd")}
		b := NewBudget(lim, nil)
		type held struct {
			r *Reservation
			a Amount
		}
		var open []held
		for i := 0; i < 60; i++ {
			if len(open) == 0 || rapid.Bool().Draw(t, "reserve") {
				a := Amount{rapid.Int64Range(0, 3000).Draw(t, "t"), rapid.Int64Range(0, 3000).Draw(t, "u")}
				r, err := b.Reserve("x", a)
				if err == nil {
					open = append(open, held{r, a})
				}
			} else {
				k := rapid.IntRange(0, len(open)-1).Draw(t, "k")
				h := open[k]
				open = append(open[:k], open[k+1:]...)
				switch rapid.IntRange(0, 2).Draw(t, "how") {
				case 0:
					h.r.Settle(Amount{rapid.Int64Range(0, h.a.Tokens).Draw(t, "st"), rapid.Int64Range(0, h.a.MicroUSD).Draw(t, "su")}, nil)
				case 1:
					h.r.Release()
				default:
					h.r.Keep()
				}
			}
			used := b.Spent().add(b.Reserved())
			if used.Tokens > lim.Tokens || used.MicroUSD > lim.MicroUSD {
				t.Fatalf("overcommitted: used %+v limits %+v", used, lim)
			}
		}
		var sum Amount
		for _, e := range b.Ledger() {
			if e.Kind != EntryReserve {
				sum = sum.add(e.Amount)
			}
		}
		if sum != b.Spent() {
			t.Fatalf("ledger spend %+v != spent %+v", sum, b.Spent())
		}
	})
}
