package matching

import (
	"strings"
	"testing"
	"time"
)

var t0 = time.Unix(1_700_000_000, 0)

func fixedNow() time.Time { return t0 }

func drain(m *Matcher, n int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		r, ok := m.Pop("A", "q")
		if !ok {
			b.WriteString(".")
			continue
		}
		b.WriteString(r.Tenant)
	}
	return b.String()
}

func add(m *Matcher, tenant string, id int64, at time.Time) {
	m.Add("A", "q", Ref{Shard: 0, TaskID: id, Tenant: tenant, VisibleAt: at})
}

func TestFairInterleavesTenants(t *testing.T) {
	m := New(Fair, nil, fixedNow)
	for i := int64(1); i <= 6; i++ {
		add(m, "n", i, t0) // noisy tenant floods first
	}
	add(m, "q", 100, t0)
	add(m, "q", 101, t0)
	if got := drain(m, 9); got != "nqnqnnnn." {
		t.Fatalf("fair order = %q", got)
	}
}

func TestFIFOServesOldestFirst(t *testing.T) {
	m := New(FIFO, nil, fixedNow)
	for i := int64(1); i <= 4; i++ {
		add(m, "n", i, t0)
	}
	add(m, "q", 100, t0)
	if got := drain(m, 5); got != "nnnnq" {
		t.Fatalf("fifo order = %q", got)
	}
}

func TestWeights(t *testing.T) {
	m := New(Fair, map[string]int{"a": 3}, fixedNow)
	for i := int64(1); i <= 8; i++ {
		add(m, "a", i, t0)
		add(m, "b", 100+i, t0)
	}
	if got := drain(m, 8); got != "aaabaaab" {
		t.Fatalf("weighted order = %q", got)
	}
}

// Within a tenant, an older-visible task (e.g. recovered from a dead
// worker) goes before newer ones even if it was added last (EVIDENCE E7).
func TestOldestVisibleFirstWithinTenant(t *testing.T) {
	m := New(Fair, nil, fixedNow)
	add(m, "a", 1, t0.Add(-time.Second))
	add(m, "a", 2, t0.Add(-time.Second))
	add(m, "a", 3, t0.Add(-time.Hour)) // recovered, oldest
	var ids []int64
	for i := 0; i < 3; i++ {
		r, _ := m.Pop("A", "q")
		ids = append(ids, r.TaskID)
	}
	if ids[0] != 3 || ids[1] != 1 || ids[2] != 2 {
		t.Fatalf("order = %v", ids)
	}
}

func TestDelayedAndDedupe(t *testing.T) {
	now := t0
	m := New(Fair, nil, func() time.Time { return now })
	add(m, "a", 1, t0.Add(2*time.Second))
	if m.Add("A", "q", Ref{TaskID: 1, Tenant: "a", VisibleAt: t0}) {
		t.Fatal("duplicate ref accepted")
	}
	if _, ok := m.Pop("A", "q"); ok {
		t.Fatal("delayed task served early")
	}
	if _, due, ok := m.Wait("A", "q"); !ok || !due.Equal(t0.Add(2*time.Second)) {
		t.Fatalf("next due = %v %v", due, ok)
	}
	now = t0.Add(2 * time.Second)
	if r, ok := m.Pop("A", "q"); !ok || r.TaskID != 1 {
		t.Fatalf("pop after due = %+v %v", r, ok)
	}
	// After a pop the ref is forgotten, so it can be re-added (e.g. released).
	if !m.Add("A", "q", Ref{TaskID: 1, Tenant: "a", VisibleAt: now}) {
		t.Fatal("re-add after pop rejected")
	}
	s := m.Stats("A", "q")
	if s.Added != 2 || s.Duplicates != 1 || s.Popped != 1 || s.Ready != 1 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestWaitWakesOnAdd(t *testing.T) {
	m := New(Fair, nil, fixedNow)
	ch, _, _ := m.Wait("A", "q")
	select {
	case <-ch:
		t.Fatal("woke before add")
	default:
	}
	add(m, "a", 1, t0)
	select {
	case <-ch:
	default:
		t.Fatal("not woken by add")
	}
}

// Fairness doesn't starve a tenant that joins late and stays small.
func TestLateTenantNotStarved(t *testing.T) {
	m := New(Fair, nil, fixedNow)
	for i := int64(1); i <= 1000; i++ {
		add(m, "n", i, t0)
	}
	drain(m, 10)
	add(m, "q", 5000, t0)
	got := drain(m, 2)
	if !strings.Contains(got, "q") {
		t.Fatalf("late tenant not served within 2 pops: %q", got)
	}
}
