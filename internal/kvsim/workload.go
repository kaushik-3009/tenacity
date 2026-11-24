package kvsim

import (
	"fmt"

	"github.com/kaushik-3009/tenacity/internal/kv"
	"github.com/kaushik-3009/tenacity/internal/raftsim"
)

// Workload decides what the simulated clients do. Each client has at most
// one operation outstanding; the driver handles sessions, retries and
// redirects, and records the history for the linearizability check.
// All calls happen on the simulator's single thread.
type Workload interface {
	// Next returns the client's next operation (the driver fills ClientID
	// and Seq), or false to stay idle this step. Clients are numbered 1..N.
	Next(s *raftsim.Sim, client int) (kv.Op, bool)
	// Completed delivers the result of the client's operation.
	Completed(s *raftsim.Sim, client int, op kv.Op, res kv.Result)
	// Step runs once per step, after message delivery, before clients act.
	Step(s *raftsim.Sim)
	// Done: nothing left that must complete (the liveness condition).
	Done(s *raftsim.Sim) bool
	// Check returns workload-specific violations after the run.
	Check() []raftsim.Violation
}

// randomWorkload issues random get/put/append/cas operations.
type randomWorkload struct {
	cfg    Config
	issued []int
}

func (w *randomWorkload) Next(s *raftsim.Sim, c int) (kv.Op, bool) {
	// New requests only during the fault phase; after healing, liveness
	// means every request already issued completes.
	if !s.FaultsActive() || w.issued[c] >= w.cfg.OpsPerClient || s.Rand().Float64() >= w.cfg.OpRate {
		return kv.Op{}, false
	}
	r := s.Rand()
	w.issued[c]++
	op := kv.Op{Key: fmt.Sprintf("k%d", r.IntN(w.cfg.Keys))}
	val := fmt.Sprintf("%d.%d,", c, w.issued[c]) // unique, so appends identify their origin
	switch x := r.IntN(10); {
	case x < 4:
		op.Type = kv.Get
	case x < 7:
		op.Type, op.Value = kv.Append, val
	case x < 8:
		op.Type, op.Value = kv.Put, val
	default:
		// The current value is unknowable here; expecting "" or a fresh
		// value makes both CAS outcomes common.
		op.Type, op.Value = kv.CAS, val
		if r.IntN(2) == 0 {
			op.Expect = ""
		}
	}
	return op, true
}

func (w *randomWorkload) Completed(*raftsim.Sim, int, kv.Op, kv.Result) {}
func (w *randomWorkload) Step(*raftsim.Sim)                             {}
func (w *randomWorkload) Done(*raftsim.Sim) bool                        { return true }
func (w *randomWorkload) Check() []raftsim.Violation                    { return nil }
