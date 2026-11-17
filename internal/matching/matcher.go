// Package matching is the in-memory dispatch index over durable tasks.
//
// Tasks are stored durably in their shard (internal/store). The Matcher only
// holds *references* to tasks believed to be unleased, and decides which one
// a poller gets next. It is a cache: losing it loses no work (the server
// rebuilds it by scanning shards at startup and periodically), and a stale
// reference is harmless because leasing is a conditional write in the shard
// (lease only if still unleased and visible). So the matcher affects
// fairness and latency, never correctness (ADR-0008).
//
// Scheduling within a queue:
//   - per tenant, tasks are served oldest-visible first (visible_at, then
//     arrival order), so recovered work is not starved by newer work;
//   - across tenants, Fair mode uses weighted round-robin (deficit
//     round-robin with unit task cost): a tenant gets up to `weight`
//     consecutive tasks per turn; FIFO mode serves the globally oldest task.
package matching

import (
	"container/heap"
	"sync"
	"time"
)

// Mode selects cross-tenant scheduling.
type Mode int

const (
	Fair Mode = iota // weighted round-robin across tenants
	FIFO             // globally oldest-visible first (baseline)
)

func (m Mode) String() string {
	if m == FIFO {
		return "fifo"
	}
	return "fair"
}

// Ref points at a durable task.
type Ref struct {
	Shard     int
	TaskID    int64 // shard-local
	Tenant    string
	VisibleAt time.Time
	seq       uint64
}

func (r Ref) key() [2]int64 { return [2]int64{int64(r.Shard), r.TaskID} }

// Stats are cumulative counters for one queue.
type Stats struct {
	Added, Duplicates, Popped int
	Ready, Delayed            int
}

type refHeap []Ref

func (h refHeap) Len() int { return len(h) }

// less orders refs by (visible_at, arrival).
func less(a, b Ref) bool {
	if !a.VisibleAt.Equal(b.VisibleAt) {
		return a.VisibleAt.Before(b.VisibleAt)
	}
	return a.seq < b.seq
}

func (h refHeap) Less(i, j int) bool { return less(h[i], h[j]) }
func (h refHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *refHeap) Push(x any)        { *h = append(*h, x.(Ref)) }
func (h *refHeap) Pop() any {
	old := *h
	r := old[len(old)-1]
	*h = old[:len(old)-1]
	return r
}

type queue struct {
	ready   map[string]*refHeap // tenant -> oldest-visible-first
	ring    []string            // tenants in first-seen order
	cur     int                 // ring position of the tenant being served
	credit  int                 // tasks the current tenant may still take this turn
	delayed refHeap             // not yet visible
	known   map[[2]int64]bool   // refs currently held (ready or delayed)
	wake    chan struct{}       // closed when anything is added
	stats   Stats
}

// Matcher holds one queue per (kind, name).
type Matcher struct {
	mu      sync.Mutex
	mode    Mode
	weights map[string]int
	now     func() time.Time
	seq     uint64
	queues  map[string]*queue
}

// New returns a matcher. weights maps tenant -> weight (default 1).
func New(mode Mode, weights map[string]int, now func() time.Time) *Matcher {
	return &Matcher{mode: mode, weights: weights, now: now, queues: map[string]*queue{}}
}

// Mode returns the scheduling mode.
func (m *Matcher) Mode() Mode { return m.mode }

func (m *Matcher) q(kind, name string) *queue {
	k := kind + "/" + name
	q, ok := m.queues[k]
	if !ok {
		q = &queue{ready: map[string]*refHeap{}, known: map[[2]int64]bool{}, wake: make(chan struct{})}
		m.queues[k] = q
	}
	return q
}

func (m *Matcher) weight(tenant string) int {
	if w := m.weights[tenant]; w > 0 {
		return w
	}
	return 1
}

// Add registers a task that is (or will be at r.VisibleAt) available.
// Duplicates of a ref already held are ignored. Returns true if added.
func (m *Matcher) Add(kind, name string, r Ref) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	q := m.q(kind, name)
	if q.known[r.key()] {
		q.stats.Duplicates++
		return false
	}
	q.known[r.key()] = true
	q.stats.Added++
	m.seq++
	r.seq = m.seq
	if r.VisibleAt.After(m.now()) {
		heap.Push(&q.delayed, r)
	} else {
		m.pushReady(q, r)
	}
	close(q.wake)
	q.wake = make(chan struct{})
	return true
}

func (m *Matcher) pushReady(q *queue, r Ref) {
	h, ok := q.ready[r.Tenant]
	if !ok {
		h = &refHeap{}
		q.ready[r.Tenant] = h
		q.ring = append(q.ring, r.Tenant)
		if len(q.ring) == 1 {
			q.cur, q.credit = 0, m.weight(r.Tenant)
		}
	}
	heap.Push(h, r)
}

func (m *Matcher) promote(q *queue) {
	now := m.now()
	for q.delayed.Len() > 0 && !q.delayed[0].VisibleAt.After(now) {
		m.pushReady(q, heap.Pop(&q.delayed).(Ref))
	}
}

// Pop removes and returns the next task to try to lease.
func (m *Matcher) Pop(kind, name string) (Ref, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q := m.q(kind, name)
	m.promote(q)
	var h *refHeap
	if m.mode == FIFO {
		h = m.oldestHead(q)
	} else {
		h = m.nextFair(q)
	}
	if h == nil {
		return Ref{}, false
	}
	r := heap.Pop(h).(Ref)
	delete(q.known, r.key())
	q.stats.Popped++
	return r, true
}

func (m *Matcher) oldestHead(q *queue) *refHeap {
	var best *refHeap
	for _, t := range q.ring {
		h := q.ready[t]
		if h.Len() == 0 {
			continue
		}
		if best == nil || less((*h)[0], (*best)[0]) {
			best = h
		}
	}
	return best
}

// nextFair: weighted round-robin. The current tenant keeps the turn while
// it has credit and tasks; otherwise the turn moves to the next tenant in
// the ring, which gets credit = weight.
func (m *Matcher) nextFair(q *queue) *refHeap {
	n := len(q.ring)
	if n == 0 {
		return nil // only delayed tasks so far
	}
	for i := 0; i <= n; i++ {
		t := q.ring[q.cur]
		if h := q.ready[t]; q.credit > 0 && h.Len() > 0 {
			q.credit--
			return h
		}
		q.cur = (q.cur + 1) % n
		q.credit = m.weight(q.ring[q.cur])
	}
	return nil
}

// Wait returns a channel closed on the next Add to the queue, and the time
// the earliest delayed task becomes visible (ok=false if none).
func (m *Matcher) Wait(kind, name string) (<-chan struct{}, time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q := m.q(kind, name)
	if q.delayed.Len() > 0 {
		return q.wake, q.delayed[0].VisibleAt, true
	}
	return q.wake, time.Time{}, false
}

// Stats returns a snapshot for a queue.
func (m *Matcher) Stats(kind, name string) Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	q := m.q(kind, name)
	s := q.stats
	s.Delayed = q.delayed.Len()
	for _, h := range q.ready {
		s.Ready += h.Len()
	}
	return s
}
