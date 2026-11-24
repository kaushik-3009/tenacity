package kvsim

import (
	"os"
	"strconv"
	"testing"

	"github.com/kaushik-3009/tenacity/internal/raftsim"
)

// TestDebugSeed prints the end state of one swarm seed:
//
//	KVSIM_DEBUG_SEED=58 [KVSIM_LOCAL_READS=1] [KVSIM_NO_DEDUP=1] [KVSIM_TRACE=1] \
//		go test ./internal/kvsim -run TestDebugSeed -v
func TestDebugSeed(t *testing.T) {
	v := os.Getenv("KVSIM_DEBUG_SEED")
	if v == "" {
		t.Skip("set KVSIM_DEBUG_SEED")
	}
	seed, _ := strconv.ParseUint(v, 10, 64)
	cfg := SwarmConfig(seed)
	cfg.LeaderLocalReads = os.Getenv("KVSIM_LOCAL_READS") != ""
	cfg.NoDedup = os.Getenv("KVSIM_NO_DEDUP") != ""
	t.Logf("config: %+v", cfg)
	debugHook = func(s *raftsim.Sim, d *driver) {
		if os.Getenv("KVSIM_TRACE") == "" || s.Now%500 != 0 {
			return
		}
		t.Logf("step %d faults=%v inflight-client-msgs=%d", s.Now, s.FaultsActive(), len(d.net))
		for _, id := range s.Peers() {
			if n := s.Node(id); n != nil {
				t.Logf("  node %d %+v applied=%d", id, n.Status(), d.applied[id])
			} else {
				t.Logf("  node %d down", id)
			}
		}
		for _, c := range d.clients {
			t.Logf("  client %d seq=%d pending=%v target=%d deadline=%d", c.id, c.seq, c.pending, c.target, c.deadline)
		}
	}
	defer func() { debugHook = nil }()
	res := Run(cfg)
	t.Logf("violations: %v stats: %+v kv: %+v\n%s", res.Violations, res.Stats, res.KV, res.Explain)
}
