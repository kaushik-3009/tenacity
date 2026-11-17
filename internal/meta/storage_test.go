package meta

import (
	"path/filepath"
	"testing"

	"tenacity/internal/raft"
)

func TestStorageSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.db")
	s, err := OpenStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	s.SetHardState(raft.HardState{Term: 3, Vote: 2, Commit: 2})
	s.Append([]raft.Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2, Data: []byte{}}, {Term: 2, Index: 3, Data: []byte("x")}})
	// Replace the suffix from index 3 (conflicting entry).
	s.Append([]raft.Entry{{Term: 3, Index: 3, Data: []byte("y")}, {Term: 3, Index: 4, Data: []byte("z")}})
	s.Close()

	r, err := OpenStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if hs := r.HardState(); hs != (raft.HardState{Term: 3, Vote: 2, Commit: 2}) {
		t.Fatalf("hard state %+v", hs)
	}
	es := r.Entries(1, r.LastIndex()+1)
	if len(es) != 4 || es[0].Data != nil || es[1].Data == nil || string(es[2].Data) != "y" || es[3].Term != 3 {
		t.Fatalf("log after reopen: %+v", es)
	}
}

// A node restarted on durable storage replays its committed log.
func TestNodeRestartsFromDurableStorage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.db")
	s, _ := OpenStorage(path)
	n := raft.NewNode(raft.Config{ID: 1, Peers: []raft.NodeID{1}, ElectionTick: 10, HeartbeatTick: 1, Rand: newRand(1)}, s)
	for i := 0; i < 25 && n.Status().State != raft.Leader; i++ {
		n.Tick()
	}
	n.Propose([]byte("a"))
	n.Propose([]byte("b"))
	before := n.Ready().Committed
	s.Close()

	s2, _ := OpenStorage(path)
	defer s2.Close()
	n2 := raft.NewNode(raft.Config{ID: 1, Peers: []raft.NodeID{1}, ElectionTick: 10, HeartbeatTick: 1, Rand: newRand(2)}, s2)
	after := n2.Ready().Committed
	if len(after) != len(before) || string(after[len(after)-1].Data) != "b" {
		t.Fatalf("replayed %d entries, had %d", len(after), len(before))
	}
}
