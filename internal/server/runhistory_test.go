package server

import (
	"encoding/json"
	"testing"

	"github.com/kaushik-3009/tenacity/api"
)

// RunHistory serves any run of a workflow, so a continue-as-new chain can be
// replayed run by run; History (and an empty run ID) serve the latest.
func TestRunHistoryServesEachRunOfAChain(t *testing.T) {
	s := newSharded(t)
	s.start("loop", "Loop")
	wt := s.poll("loop")
	first := wt.RunID
	s.mustComplete(wt, api.Command{Type: api.CommandContinueAsNew, Input: json.RawMessage(`2`)})
	s.start("other", "Loop")

	latest, err := s.svc.Describe(s.ctx, "loop")
	if err != nil || latest.RunID == first {
		t.Fatalf("latest = %+v, %v", latest, err)
	}
	h, err := s.svc.RunHistory(s.ctx, "loop", first)
	if err != nil || h.RunID != first {
		t.Fatalf("first run history = %+v, %v", h, err)
	}
	if last := h.Events[len(h.Events)-1]; last.Type != api.EventWorkflowContinuedAsNew || last.NewRunID != latest.RunID {
		t.Fatalf("first run ends with %+v", last)
	}
	h, err = s.svc.RunHistory(s.ctx, "loop", "")
	if err != nil || h.RunID != latest.RunID || h.Events[0].ContinuedFromRunID != first {
		t.Fatalf("latest run history = %+v, %v", h, err)
	}
	other, _ := s.svc.Describe(s.ctx, "other")
	if _, err := s.svc.RunHistory(s.ctx, "loop", other.RunID); !api.IsCode(err, api.CodeNotFound) {
		t.Fatalf("another workflow's run: err = %v, want not_found", err)
	}
	if _, err := s.svc.RunHistory(s.ctx, "loop", "no-such-run"); !api.IsCode(err, api.CodeNotFound) {
		t.Fatalf("unknown run: err = %v, want not_found", err)
	}
}
