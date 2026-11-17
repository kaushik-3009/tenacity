// Package effector is a mock external system with real side effects, used
// as the source of truth for "duplicate side effects" in crash tests.
//
// It models a key-native effector (ADR-0003 class 1, like Stripe's
// Idempotency-Key): a request whose key was already applied returns the
// original receipt without applying again. Every request also names the
// *logical* effect it belongs to (e.g. "wf-17/charge"), chosen by the
// workflow, independently of the engine's key. A logical effect applied
// under two different keys is a duplicate the key failed to prevent, which
// is exactly the bug we're testing for (e.g. keys that change between retries).
//
// With dedup disabled (negative control) every request is applied, so a
// crash test that retries effects MUST see duplicates; if it doesn't, the
// harness can't detect them.
package effector

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"
)

// Request applies one effect.
type Request struct {
	Key       string          `json:"key"`
	LogicalID string          `json:"logical_id"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

// Response is returned for every request.
type Response struct {
	Receipt      string `json:"receipt"`
	Deduplicated bool   `json:"deduplicated"`
}

type applied struct {
	Key       string
	LogicalID string
	Receipt   string
	At        time.Time
}

// Ledger records every request and every applied effect.
type Ledger struct {
	mu        sync.Mutex
	dedup     bool
	byKey     map[string]*applied
	byLogical map[string][]*applied
	requests  int
	dedupHits int
	seq       int
}

// New returns a ledger. dedup=false is the negative control.
func New(dedup bool) *Ledger {
	return &Ledger{dedup: dedup, byKey: map[string]*applied{}, byLogical: map[string][]*applied{}}
}

// Apply performs (or deduplicates) an effect.
func (l *Ledger) Apply(r Request) Response {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.requests++
	if a, ok := l.byKey[r.Key]; ok && l.dedup {
		l.dedupHits++
		return Response{Receipt: a.Receipt, Deduplicated: true}
	}
	l.seq++
	a := &applied{Key: r.Key, LogicalID: r.LogicalID, Receipt: fmt.Sprintf("rcpt-%06d", l.seq), At: time.Now()}
	l.byKey[r.Key] = a
	l.byLogical[r.LogicalID] = append(l.byLogical[r.LogicalID], a)
	return Response{Receipt: a.Receipt}
}

// Handler serves POST /apply.
func (l *Ledger) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /apply", func(w http.ResponseWriter, r *http.Request) {
		var req Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Key == "" || req.LogicalID == "" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(l.Apply(req))
	})
	return mux
}

// Stats summarises the ledger.
type Stats struct {
	Dedup     bool `json:"dedup_enabled"`
	Requests  int  `json:"requests"`
	Applied   int  `json:"applied"`
	DedupHits int  `json:"dedup_hits"` // retries that would have duplicated without the key
	// DuplicateEffects lists logical effects applied more than once.
	DuplicateEffects []string `json:"duplicate_effects"`
}

func (l *Ledger) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := Stats{Dedup: l.dedup, Requests: l.requests, Applied: len(l.byKey), DedupHits: l.dedupHits, DuplicateEffects: []string{}}
	if !l.dedup {
		s.Applied = l.seq
	}
	for id, as := range l.byLogical {
		if len(as) > 1 {
			s.DuplicateEffects = append(s.DuplicateEffects, id)
		}
	}
	sort.Strings(s.DuplicateEffects)
	return s
}

// AppliedFor returns the receipts applied for a logical effect.
func (l *Ledger) AppliedFor(logicalID string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, a := range l.byLogical[logicalID] {
		out = append(out, a.Receipt)
	}
	return out
}
