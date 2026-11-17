// Package linz checks whether a concurrent history of operations is
// linearizable with respect to a sequential model.
//
// The algorithm is Wing & Gong's backtracking search with Lowe's
// memoization of (set of linearized ops, model state), the same approach
// as Porcupine: walk the history in real-time order; at each call event try
// to linearize that operation now (model accepts its output from the
// current state), and when a return event is reached whose operation has
// not been linearized, backtrack. A history is linearizable iff the search
// linearizes every operation.
//
// Histories are partitioned first (Model.Partition), e.g. per key: a history
// is linearizable iff each partition is (Herlihy & Wing's locality), which
// keeps the exponential search small.
package linz

import (
	"fmt"
	"sort"
	"strings"
)

// Operation is one completed client operation. Call and Return are real-time
// stamps from a single global counter: A happened before B iff
// A.Return < B.Call.
type Operation struct {
	ClientID int
	Input    any
	Output   any
	Call     int64
	Return   int64
}

// Model is a sequential specification.
type Model struct {
	// Partition splits a history into independent sub-histories (optional).
	Partition func([]Operation) [][]Operation
	Init      func() any
	// Step applies input to state; ok reports whether output is what the
	// sequential spec would return.
	Step func(state, input, output any) (ok bool, next any)
	// Key renders a state for memoization (states must be comparable by it).
	Key func(state any) string
	// Describe renders an operation for reports (optional).
	Describe func(input, output any) string
}

// Result of a check.
type Result struct {
	OK bool
	// On failure: the partition that is not linearizable, sorted by call
	// time, and the longest prefix (by count) the search managed to
	// linearize, which usually points at the offending operation.
	Bad           []Operation
	LongestPrefix []Operation
}

// Explain renders a failing result.
func (r Result) Explain(m Model) string {
	if r.OK {
		return "linearizable"
	}
	desc := func(o Operation) string {
		if m.Describe != nil {
			return m.Describe(o.Input, o.Output)
		}
		return fmt.Sprintf("%v -> %v", o.Input, o.Output)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "not linearizable (%d ops in partition)\n  history:\n", len(r.Bad))
	for _, o := range r.Bad {
		fmt.Fprintf(&b, "    [%d,%d] c%d %s\n", o.Call, o.Return, o.ClientID, desc(o))
	}
	b.WriteString("  longest linearizable order found:\n")
	for _, o := range r.LongestPrefix {
		fmt.Fprintf(&b, "    c%d %s\n", o.ClientID, desc(o))
	}
	return b.String()
}

// Check reports whether history is linearizable under m.
func Check(m Model, history []Operation) Result {
	parts := [][]Operation{history}
	if m.Partition != nil {
		parts = m.Partition(history)
	}
	for _, p := range parts {
		if ok, longest := checkOne(m, p); !ok {
			bad := append([]Operation{}, p...)
			sort.Slice(bad, func(i, j int) bool { return bad[i].Call < bad[j].Call })
			return Result{Bad: bad, LongestPrefix: longest}
		}
	}
	return Result{OK: true}
}

// entry is a node in the doubly linked list of call/return events.
type entry struct {
	call       bool
	id         int // operation index
	time       int64
	match      *entry // call -> its return
	prev, next *entry
}

func buildList(h []Operation) *entry {
	var es []*entry
	for i, o := range h {
		c := &entry{call: true, id: i, time: o.Call}
		r := &entry{id: i, time: o.Return}
		c.match = r
		es = append(es, c, r)
	}
	// Real-time order. At equal stamps, calls go first: equal stamps are
	// treated as overlapping, which can only make the check more lenient,
	// never report a false violation.
	sort.SliceStable(es, func(i, j int) bool {
		if es[i].time != es[j].time {
			return es[i].time < es[j].time
		}
		return es[i].call && !es[j].call
	})
	head := &entry{id: -1}
	cur := head
	for _, e := range es {
		cur.next, e.prev = e, cur
		cur = e
	}
	return head
}

// lift removes a call entry and its return from the list.
func lift(e *entry) {
	e.prev.next = e.next
	e.next.prev = e.prev
	r := e.match
	r.prev.next = r.next
	if r.next != nil {
		r.next.prev = r.prev
	}
}

// unlift reinserts them (exact inverse of lift, applied in LIFO order).
func unlift(e *entry) {
	r := e.match
	r.prev.next = r
	if r.next != nil {
		r.next.prev = r
	}
	e.prev.next = e
	e.next.prev = e
}

type bitset []uint64

func newBitset(n int) bitset          { return make(bitset, (n+63)/64) }
func (b bitset) set(i int)            { b[i/64] |= 1 << (i % 64) }
func (b bitset) clear(i int)          { b[i/64] &^= 1 << (i % 64) }
func (b bitset) key() string          { return fmt.Sprint([]uint64(b)) }
func (b bitset) withSet(i int) bitset { c := append(bitset{}, b...); c.set(i); return c }

func checkOne(m Model, h []Operation) (bool, []Operation) {
	if len(h) == 0 {
		return true, nil
	}
	head := buildList(h)
	type frame struct {
		e     *entry
		state any
	}
	var stack []frame
	lin := newBitset(len(h))
	seen := map[string]bool{}
	state := m.Init()
	var longest []int
	e := head.next
	for head.next != nil {
		if e.call {
			o := h[e.id]
			if ok, next := m.Step(state, o.Input, o.Output); ok {
				k := lin.withSet(e.id).key() + "|" + m.Key(next)
				if !seen[k] {
					seen[k] = true
					stack = append(stack, frame{e, state})
					state = next
					lin.set(e.id)
					lift(e)
					if len(stack) > len(longest) {
						longest = longest[:0]
						for _, f := range stack {
							longest = append(longest, f.e.id)
						}
					}
					e = head.next
					continue
				}
			}
			e = e.next
			continue
		}
		// A return whose call is not linearized: every candidate before it
		// has been tried, so undo the last choice and try the next one.
		if len(stack) == 0 {
			out := make([]Operation, len(longest))
			for i, id := range longest {
				out[i] = h[id]
			}
			return false, out
		}
		f := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = f.state
		lin.clear(f.e.id)
		unlift(f.e)
		e = f.e.next
	}
	return true, nil
}
