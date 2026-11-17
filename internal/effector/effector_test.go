package effector

import "testing"

func TestDedupByKey(t *testing.T) {
	l := New(true)
	a := l.Apply(Request{Key: "k1", LogicalID: "wf/charge"})
	b := l.Apply(Request{Key: "k1", LogicalID: "wf/charge"})
	if a.Deduplicated || !b.Deduplicated || a.Receipt != b.Receipt {
		t.Fatalf("a=%+v b=%+v", a, b)
	}
	s := l.Stats()
	if s.Requests != 2 || s.Applied != 1 || s.DedupHits != 1 || len(s.DuplicateEffects) != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

// A logical effect retried under a *different* key is a duplicate even with
// dedup on: that is the bug class the chaos test hunts for.
func TestDifferentKeySameLogicalEffectIsDuplicate(t *testing.T) {
	l := New(true)
	l.Apply(Request{Key: "k1", LogicalID: "wf/charge"})
	l.Apply(Request{Key: "k2", LogicalID: "wf/charge"})
	if s := l.Stats(); len(s.DuplicateEffects) != 1 || s.DuplicateEffects[0] != "wf/charge" {
		t.Fatalf("stats = %+v", s)
	}
}

func TestNoDedupNegativeControl(t *testing.T) {
	l := New(false)
	l.Apply(Request{Key: "k1", LogicalID: "wf/email"})
	l.Apply(Request{Key: "k1", LogicalID: "wf/email"})
	s := l.Stats()
	if s.Applied != 2 || len(s.DuplicateEffects) != 1 || len(l.AppliedFor("wf/email")) != 2 {
		t.Fatalf("stats = %+v", s)
	}
}
