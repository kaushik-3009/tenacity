package kv

import (
	"testing"

	"tenacity/internal/linz"
)

func TestRetryReturnsCachedResultWithoutReexecuting(t *testing.T) {
	sm := New(Options{})
	a := Op{ClientID: 1, Seq: 1, Type: Append, Key: "k", Value: "x"}
	sm.Apply(a)
	sm.Apply(a) // same request committed twice (client retried)
	if got := sm.Read("k"); got != "x" {
		t.Fatalf("append executed twice: %q", got)
	}
	if sm.Executed != 1 {
		t.Fatalf("executed %d times", sm.Executed)
	}
	g := Op{ClientID: 1, Seq: 2, Type: Get, Key: "k"}
	sm.Apply(Op{ClientID: 2, Seq: 1, Type: Put, Key: "k", Value: "y"})
	first := sm.Apply(g)
	sm.Apply(Op{ClientID: 2, Seq: 2, Type: Put, Key: "k", Value: "z"})
	// A retried read returns the value it saw when first executed: the
	// client may already have acted on it.
	if again := sm.Apply(g); again != first || first.Value != "y" {
		t.Fatalf("retried get = %+v, first = %+v", again, first)
	}
	if r := sm.Apply(a); !r.Stale {
		t.Fatalf("old seq not reported stale: %+v", r)
	}
}

func TestDisableDedupExecutesTwice(t *testing.T) {
	sm := New(Options{DisableDedup: true})
	a := Op{ClientID: 1, Seq: 1, Type: Append, Key: "k", Value: "x"}
	sm.Apply(a)
	sm.Apply(a)
	if sm.Read("k") != "xx" {
		t.Fatal("negative control is not negative")
	}
}

func TestCAS(t *testing.T) {
	sm := New(Options{})
	if r := sm.Apply(Op{ClientID: 1, Seq: 1, Type: CAS, Key: "owner", Expect: "", Value: "n1"}); !r.OK {
		t.Fatal("cas from empty failed")
	}
	if r := sm.Apply(Op{ClientID: 2, Seq: 1, Type: CAS, Key: "owner", Expect: "", Value: "n2"}); r.OK || r.Value != "n1" {
		t.Fatalf("second claim: %+v", r)
	}
}

func TestEncodeRoundTripNeverNil(t *testing.T) {
	op := Op{ClientID: 7, Seq: 3, Type: CAS, Key: "a", Value: "b", Expect: "c"}
	b := Encode(op)
	if b == nil {
		t.Fatal("nil encoding collides with the Raft no-op marker")
	}
	if got, err := Decode(b); err != nil || got != op {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestModelRejectsDuplicateAppend(t *testing.T) {
	ok := func(v string) Result { return Result{OK: true, Value: v} }
	h := []linz.Operation{
		{ClientID: 1, Input: Op{Type: Append, Key: "k", Value: "x"}, Output: ok(""), Call: 0, Return: 1},
		{ClientID: 2, Input: Op{Type: Get, Key: "k"}, Output: ok("xx"), Call: 2, Return: 3},
	}
	if linz.Check(Model(), h).OK {
		t.Fatal("double-applied append accepted")
	}
	h[1].Output = ok("x")
	if !linz.Check(Model(), h).OK {
		t.Fatal("correct history rejected")
	}
}
