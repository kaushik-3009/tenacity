package raftsim

import (
	"fmt"
	"os"
	"testing"
)

func TestDebugSeed(t *testing.T) {
	if os.Getenv("SIM_DEBUG_SEED") == "" {
		t.Skip("set SIM_DEBUG_SEED")
	}
	var seed uint64
	fmt.Sscan(os.Getenv("SIM_DEBUG_SEED"), &seed)
	s := New(DefaultConfig(seed), nil)
	for s.Now < s.cfg.Steps && len(s.viol) == 0 {
		s.step()
	}
	s.faults, s.group = false, nil
	for _, sn := range s.nodes {
		if sn.node == nil {
			s.start(sn)
		}
	}
	for i := 0; i < 300; i++ {
		s.step()
		if i%20 == 0 {
			line := fmt.Sprintf("t=%d", s.Now)
			for _, sn := range s.nodes {
				st := sn.node.Status()
				line += fmt.Sprintf(" | n%d %s t%d lead%d last%d(t%d) commit%d tick/%d vote%d", sn.id, st.State.String()[:1], st.Term, st.Lead, st.LastIndex, sn.st.Term(st.LastIndex), st.Commit, sn.tickEvery, sn.st.HardState().Vote)
			}
			t.Log(line)
		}
	}
}
