package kvsim

import (
	"flag"
	"reflect"
	"testing"
)

var seeds = flag.Int("kv.seeds", 200, "number of swarm seeds for TestKVSwarmSeeds")

func TestKVSwarmSeeds(t *testing.T) {
	n := *seeds
	if testing.Short() {
		n = 30
	}
	var agg Stats
	for seed := uint64(1); seed <= uint64(n); seed++ {
		res := Run(SwarmConfig(seed))
		for _, v := range res.Violations {
			t.Errorf("%s\n%s", v, res.Explain)
		}
		if t.Failed() {
			t.Fatalf("stopping at seed %d (reproduce: SwarmConfig(%d))", seed, seed)
		}
		agg.Ops += res.KV.Ops
		agg.Retries += res.KV.Retries
		agg.Redirects += res.KV.Redirects
		agg.DupCommits += res.KV.DupCommits
	}
	t.Logf("%d seeds: ops=%d retries=%d redirects=%d deduplicated_commits=%d", n, agg.Ops, agg.Retries, agg.Redirects, agg.DupCommits)
	// The test is only meaningful if retries actually committed twice.
	if agg.DupCommits == 0 || agg.Redirects == 0 {
		t.Fatalf("retry paths not exercised: %+v", agg)
	}
}

func TestKVIsDeterministic(t *testing.T) {
	for seed := uint64(1); seed <= 10; seed++ {
		a, b := Run(SwarmConfig(seed)), Run(SwarmConfig(seed))
		if a.TraceHash != b.TraceHash || !reflect.DeepEqual(a.History, b.History) {
			t.Fatalf("seed %d not reproducible", seed)
		}
	}
}

// Negative controls: each planted bug must be caught on some seed, or the
// checks above prove nothing.
func TestNegativeControls(t *testing.T) {
	var first100 []uint64
	for s := uint64(1); s <= 100; s++ {
		first100 = append(first100, s)
	}
	for _, nc := range []struct {
		name  string
		mut   func(*Config)
		seeds []uint64
	}{
		// Duplicated appends: caught on most seeds.
		{"no-dedup", func(c *Config) { c.NoDedup = true }, first100},
		// Stale reads need a read to hit a deposed or not-yet-caught-up
		// leader right after a conflicting write completed: rare (about 1 in
		// 300 swarm seeds; `raftsim -kv -kv-local-reads -seeds 10000`). Pin
		// some. Re-pinned when snapshots changed the schedules (EVIDENCE E20).
		{"leader-local-reads", func(c *Config) { c.LeaderLocalReads = true }, []uint64{500, 1148, 1180, 1376, 1589}},
	} {
		caught := 0
		for _, seed := range nc.seeds {
			cfg := SwarmConfig(seed)
			nc.mut(&cfg)
			for _, v := range Run(cfg).Violations {
				if v.Kind == "Linearizability" {
					caught++
					break
				}
			}
		}
		t.Logf("%s: caught on %d/%d seeds", nc.name, caught, len(nc.seeds))
		if caught == 0 || (len(nc.seeds) < 10 && caught != len(nc.seeds)) {
			t.Errorf("%s: caught on %d/%d seeds", nc.name, caught, len(nc.seeds))
		}
	}
}
