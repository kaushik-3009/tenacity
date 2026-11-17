package raftsim

import (
	"flag"
	"testing"
)

var seeds = flag.Int("sim.seeds", 300, "number of seeds for TestSimSeeds")

func TestSimSeeds(t *testing.T) {
	n := *seeds
	if testing.Short() {
		n = 50
	}
	var agg Stats
	for seed := uint64(1); seed <= uint64(n); seed++ {
		res := New(DefaultConfig(seed), nil).Run()
		for _, v := range res.Violations {
			t.Errorf("%s", v)
		}
		agg.Crashes += res.Stats.Crashes
		agg.Partitions += res.Stats.Partitions
		agg.Elections += res.Stats.Elections
		agg.Committed += res.Stats.Committed
		agg.Dropped += res.Stats.Dropped
		if t.Failed() {
			t.Fatalf("stopping at seed %d (reproduce: DefaultConfig(%d))", seed, seed)
		}
	}
	t.Logf("%d seeds: crashes=%d partitions=%d elections=%d committed_entries=%d dropped_msgs=%d",
		n, agg.Crashes, agg.Partitions, agg.Elections, agg.Committed, agg.Dropped)
	if agg.Crashes == 0 || agg.Partitions == 0 || agg.Elections < n {
		t.Fatalf("faults not exercised: %+v", agg)
	}
}

// The same seed must reproduce the same run exactly.
func TestSimIsDeterministic(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		a := New(DefaultConfig(seed), nil).Run()
		b := New(DefaultConfig(seed), nil).Run()
		if a.TraceHash != b.TraceHash || a.Stats != b.Stats {
			t.Fatalf("seed %d not reproducible: %x vs %x", seed, a.TraceHash, b.TraceHash)
		}
	}
	if New(DefaultConfig(1), nil).Run().TraceHash == New(DefaultConfig(2), nil).Run().TraceHash {
		t.Fatal("different seeds produced the same trace (hash not covering the run?)")
	}
}

// Regression: a stale-log node with a fast clock kept re-arming the
// election timers of up-to-date nodes via higher-term vote requests, so no
// leader could ever be elected after healing (liveness).
func TestRegressionSeed74NoElectionLivelock(t *testing.T) {
	res := New(DefaultConfig(74), nil).Run()
	if len(res.Violations) != 0 {
		t.Fatalf("%v", res.Violations)
	}
	t.Logf("converged %d steps after healing", res.Stats.HealStepsToConverge)
}
