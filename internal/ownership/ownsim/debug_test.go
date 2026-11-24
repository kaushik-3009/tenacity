package ownsim

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/kaushik-3009/tenacity/internal/raftsim"
)

// TestDebugSeed writes a Raft-level trace of one swarm seed to a file:
//
//	OWNSIM_DEBUG_SEED=9736 OWNSIM_TRACE_OUT=trace.txt go test ./internal/ownership/ownsim -run TestDebugSeed -v
func TestDebugSeed(t *testing.T) {
	v := os.Getenv("OWNSIM_DEBUG_SEED")
	if v == "" {
		t.Skip("set OWNSIM_DEBUG_SEED")
	}
	seed, _ := strconv.ParseUint(v, 10, 64)
	var b strings.Builder
	raftsim.DebugTrace = func(line string) { b.WriteString(line); b.WriteByte('\n') }
	defer func() { raftsim.DebugTrace = nil }()
	kc, oc := SwarmConfig(seed)
	t.Logf("raft config: %+v", kc.Sim)
	res := Run(kc, oc)
	t.Logf("violations: %v", res.Violations)
	if out := os.Getenv("OWNSIM_TRACE_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}
