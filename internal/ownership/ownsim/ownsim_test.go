package ownsim

import (
	"flag"
	"reflect"
	"testing"
)

var seeds = flag.Int("own.seeds", 200, "number of swarm seeds for TestOwnershipSwarmSeeds")

func TestOwnershipSwarmSeeds(t *testing.T) {
	n := *seeds
	if testing.Short() {
		n = 30
	}
	agg := map[string]int{}
	for seed := uint64(1); seed <= uint64(n); seed++ {
		kc, oc := SwarmConfig(seed)
		res := Run(kc, oc)
		for _, v := range res.Violations {
			t.Errorf("%s\n%s", v, res.Explain)
		}
		if t.Failed() {
			t.Fatalf("stopping at seed %d (reproduce: SwarmConfig(%d))", seed, seed)
		}
		for k, v := range res.Workload {
			agg[k] += v
		}
	}
	t.Logf("%d seeds: %v", n, agg)
	// Only meaningful if takeovers happened and fencing actually rejected
	// writes from deposed owners.
	if agg["claims_won"] == 0 || agg["writes_fenced"] == 0 || agg["late_writes_sent"] == 0 {
		t.Fatalf("protocol paths not exercised: %v", agg)
	}
}

func TestOwnershipIsDeterministic(t *testing.T) {
	for seed := uint64(1); seed <= 10; seed++ {
		kc, oc := SwarmConfig(seed)
		a, b := Run(kc, oc), Run(kc, oc)
		if a.TraceHash != b.TraceHash || !reflect.DeepEqual(a.History, b.History) || !reflect.DeepEqual(a.Workload, b.Workload) {
			t.Fatalf("seed %d not reproducible", seed)
		}
	}
}

func TestNegativeControls(t *testing.T) {
	for _, nc := range []struct {
		name string
		mut  func(*Config)
		want string
	}{
		{"no-fencing", func(c *Config) { c.NoFencing = true }, "StaleWriteAccepted"},
		{"blind-claims", func(c *Config) { c.BlindClaims = true }, "EpochClaimedTwice"},
	} {
		caught := 0
		for seed := uint64(1); seed <= 100; seed++ {
			kc, oc := SwarmConfig(seed)
			nc.mut(&oc)
			for _, v := range Run(kc, oc).Violations {
				if v.Kind == nc.want {
					caught++
					break
				}
			}
		}
		t.Logf("%s: %s on %d/100 seeds", nc.name, nc.want, caught)
		if caught == 0 {
			t.Errorf("%s never caught", nc.name)
		}
	}
}

// Regression: a term-24 leader elected (delayed vote reply) after term 25
// had committed index 8 was reported as a Leader Completeness violation. The
// property only covers entries committed in earlier terms; the checker now
// tracks the term each index was committed in (raftsim.checkCompleteness).
func TestRegressionSeed9736StaleTermLeaderIsNotAViolation(t *testing.T) {
	kc, oc := SwarmConfig(9736)
	if res := Run(kc, oc); len(res.Violations) != 0 {
		t.Fatalf("%v", res.Violations)
	}
}
