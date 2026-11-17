package ownership

import "testing"

func TestRecordRoundTrip(t *testing.T) {
	for _, r := range []Record{{}, {"node-1", 1}, {"a@b", 42}} {
		got, err := Parse(r.String())
		if err != nil || got != r {
			t.Fatalf("%+v -> %q -> %+v %v", r, r.String(), got, err)
		}
	}
	for _, bad := range []string{"x", "@3", "n@0", "n@-1", "n@x"} {
		if _, err := Parse(bad); err == nil {
			t.Fatalf("parsed %q", bad)
		}
	}
}

func TestClaimBumpsEpochAndExpectsWhatWasRead(t *testing.T) {
	op := ClaimOp(3, "a@7", Record{"a", 7}, "b")
	if op.Key != "shard/3" || op.Expect != "a@7" || op.Value != "b@8" {
		t.Fatalf("%+v", op)
	}
	if n, ok := ShardOfKey(op.Key); !ok || n != 3 {
		t.Fatal("ShardOfKey")
	}
}

// Same rules as store.TestAcquireRules / TestDeposedOwnerIsFenced.
func TestFenceRules(t *testing.T) {
	var f Fence
	if f.Acquire("a", 0) || f.Write(0) {
		t.Fatal("epoch 0")
	}
	if !f.Acquire("a", 5) {
		t.Fatal("acquire")
	}
	if !f.Acquire("a", 5) {
		t.Fatal("idempotent re-acquire (same owner, same epoch)")
	}
	if f.Acquire("b", 5) || f.Acquire("b", 4) {
		t.Fatal("same-epoch other owner or lower epoch accepted")
	}
	if !f.Write(5) {
		t.Fatal("current owner's write rejected")
	}
	if !f.Acquire("b", 6) || f.Write(5) || !f.Write(6) {
		t.Fatal("deposed owner not fenced")
	}
}
