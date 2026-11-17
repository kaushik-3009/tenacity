package raft

import "fmt"

// HardState is the state Raft must persist before sending any message that
// depends on it (Raft paper, Figure 2: currentTerm, votedFor; plus commit).
type HardState struct {
	Term   uint64
	Vote   NodeID
	Commit uint64
}

// Storage is the durable part of a node: hard state and log. Writes are
// assumed durable when the call returns (a real implementation fsyncs).
// The simulator keeps a node's Storage across crashes and drops everything
// else.
type Storage interface {
	HardState() HardState
	SetHardState(HardState)
	// LastIndex is the index of the last entry (0 if empty).
	LastIndex() uint64
	// Term returns the term of entry i (0 for i == 0). i must be <= LastIndex.
	Term(i uint64) uint64
	// Entries returns entries [lo, hi), 1 <= lo <= hi <= LastIndex()+1.
	Entries(lo, hi uint64) []Entry
	// Append writes entries; entries[0].Index may be <= LastIndex, in
	// which case the existing suffix from that index is replaced.
	Append(entries []Entry)
}

// MemoryStorage is an in-memory Storage (used by the simulator, where
// "durable" means "survives a simulated crash").
type MemoryStorage struct {
	hs  HardState
	log []Entry // log[i] has Index i+1
	// OnTruncate, if set, is called with the first index of a replaced
	// suffix. The simulator uses it to check Leader Append-Only.
	OnTruncate func(from uint64)
}

func (s *MemoryStorage) HardState() HardState     { return s.hs }
func (s *MemoryStorage) SetHardState(h HardState) { s.hs = h }
func (s *MemoryStorage) LastIndex() uint64        { return uint64(len(s.log)) }

func (s *MemoryStorage) Term(i uint64) uint64 {
	if i == 0 {
		return 0
	}
	if i > uint64(len(s.log)) {
		panic(fmt.Sprintf("raft: Term(%d) beyond last index %d", i, len(s.log)))
	}
	return s.log[i-1].Term
}

func (s *MemoryStorage) Entries(lo, hi uint64) []Entry {
	if lo < 1 || lo > hi || hi > uint64(len(s.log))+1 {
		panic(fmt.Sprintf("raft: Entries(%d,%d) with last index %d", lo, hi, len(s.log)))
	}
	return append([]Entry(nil), s.log[lo-1:hi-1]...)
}

func (s *MemoryStorage) Append(es []Entry) {
	if len(es) == 0 {
		return
	}
	first := es[0].Index
	if first < 1 || first > uint64(len(s.log))+1 {
		panic(fmt.Sprintf("raft: Append at %d with last index %d (gap)", first, len(s.log)))
	}
	if first <= uint64(len(s.log)) {
		if s.OnTruncate != nil {
			s.OnTruncate(first)
		}
		s.log = s.log[:first-1]
	}
	for i, e := range es {
		if e.Index != first+uint64(i) {
			panic("raft: non-contiguous entries in Append")
		}
		var data []byte
		if e.Data != nil { // keep nil (no-op marker) distinct from empty
			data = append([]byte{}, e.Data...)
		}
		s.log = append(s.log, Entry{Term: e.Term, Index: e.Index, Data: data})
	}
}
