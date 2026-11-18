package raft

import "fmt"

// HardState is the state Raft must persist before sending any message that
// depends on it (Raft paper, Figure 2: currentTerm, votedFor; plus commit).
type HardState struct {
	Term   uint64
	Vote   NodeID
	Commit uint64
}

// Snapshot is the application state after applying every entry up to and
// including Index (whose term is Term). It replaces that log prefix
// (ADR-0016). Index 0 means "no snapshot".
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Storage is the durable part of a node: hard state, latest snapshot and
// the log after it. Writes are assumed durable when the call returns (a
// real implementation fsyncs). The simulator keeps a node's Storage across
// crashes and drops everything else.
type Storage interface {
	HardState() HardState
	SetHardState(HardState)
	// Snapshot returns the latest snapshot (Index 0 if none).
	Snapshot() Snapshot
	// FirstIndex is the index of the first entry still in the log:
	// Snapshot().Index + 1.
	FirstIndex() uint64
	// LastIndex is the index of the last entry, or Snapshot().Index if the
	// log after the snapshot is empty.
	LastIndex() uint64
	// Term returns the term of entry i, for Snapshot().Index <= i <=
	// LastIndex (0 for i == 0).
	Term(i uint64) uint64
	// Entries returns entries [lo, hi), FirstIndex <= lo <= hi <= LastIndex()+1.
	Entries(lo, hi uint64) []Entry
	// Append writes entries; FirstIndex <= entries[0].Index <= LastIndex+1.
	// The existing suffix from entries[0].Index is replaced.
	Append(entries []Entry)
	// Compact makes snap (built by the application at an applied index) the
	// latest snapshot and drops the log up to and including snap.Index.
	Compact(snap Snapshot)
	// InstallSnapshot replaces the whole log with snap (received from the
	// leader; the local log does not contain snap.Index at snap.Term).
	InstallSnapshot(snap Snapshot)
}

// MemoryStorage is an in-memory Storage (used by the simulator, where
// "durable" means "survives a simulated crash").
type MemoryStorage struct {
	hs   HardState
	snap Snapshot
	log  []Entry // log[i] has Index snap.Index+1+i
	// OnTruncate, if set, is called with the first index of a replaced
	// suffix. The simulator uses it to check Leader Append-Only.
	OnTruncate func(from uint64)
}

func (s *MemoryStorage) HardState() HardState     { return s.hs }
func (s *MemoryStorage) SetHardState(h HardState) { s.hs = h }
func (s *MemoryStorage) Snapshot() Snapshot {
	sn := s.snap
	sn.Data = append([]byte(nil), sn.Data...)
	return sn
}
func (s *MemoryStorage) FirstIndex() uint64 { return s.snap.Index + 1 }
func (s *MemoryStorage) LastIndex() uint64  { return s.snap.Index + uint64(len(s.log)) }

func (s *MemoryStorage) Term(i uint64) uint64 {
	switch {
	case i == s.snap.Index:
		return s.snap.Term // 0 when there is no snapshot and i == 0
	case i < s.snap.Index:
		panic(fmt.Sprintf("raft: Term(%d) compacted (snapshot at %d)", i, s.snap.Index))
	case i > s.LastIndex():
		panic(fmt.Sprintf("raft: Term(%d) beyond last index %d", i, s.LastIndex()))
	}
	return s.log[i-s.snap.Index-1].Term
}

func (s *MemoryStorage) Entries(lo, hi uint64) []Entry {
	if lo < s.FirstIndex() || lo > hi || hi > s.LastIndex()+1 {
		panic(fmt.Sprintf("raft: Entries(%d,%d) with first index %d, last index %d", lo, hi, s.FirstIndex(), s.LastIndex()))
	}
	off := s.snap.Index + 1
	return append([]Entry(nil), s.log[lo-off:hi-off]...)
}

func (s *MemoryStorage) Append(es []Entry) {
	if len(es) == 0 {
		return
	}
	first := es[0].Index
	if first < s.FirstIndex() || first > s.LastIndex()+1 {
		panic(fmt.Sprintf("raft: Append at %d with first index %d, last index %d", first, s.FirstIndex(), s.LastIndex()))
	}
	if first <= s.LastIndex() {
		if s.OnTruncate != nil {
			s.OnTruncate(first)
		}
		s.log = s.log[:first-s.snap.Index-1]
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

func (s *MemoryStorage) Compact(snap Snapshot) {
	if snap.Index <= s.snap.Index || snap.Index > s.LastIndex() || s.Term(snap.Index) != snap.Term {
		panic(fmt.Sprintf("raft: Compact(%d, term %d) with snapshot %d, last index %d", snap.Index, snap.Term, s.snap.Index, s.LastIndex()))
	}
	s.log = append([]Entry(nil), s.log[snap.Index-s.snap.Index:]...)
	s.snap = Snapshot{Index: snap.Index, Term: snap.Term, Data: append([]byte(nil), snap.Data...)}
}

func (s *MemoryStorage) InstallSnapshot(snap Snapshot) {
	s.log = nil
	s.snap = Snapshot{Index: snap.Index, Term: snap.Term, Data: append([]byte(nil), snap.Data...)}
}
