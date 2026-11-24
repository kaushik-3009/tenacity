package meta

import (
	"path/filepath"
	"testing"

	"github.com/kaushik-3009/tenacity/internal/raft"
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

// The commit index is written lazily (with the next Append or on Close).
// After a crash that loses it, the node replays less at once but recovers
// every committed entry once it hears from a leader (here: itself, after
// re-election). Term and vote are never lost.
func TestCrashLosingLazyCommitRecovers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.db")
	s, _ := OpenStorage(path)
	n := raft.NewNode(raft.Config{ID: 1, Peers: []raft.NodeID{1}, ElectionTick: 10, HeartbeatTick: 1, Rand: newRand(1)}, s)
	for i := 0; i < 25 && n.Status().State != raft.Leader; i++ {
		n.Tick()
	}
	n.Propose([]byte("a"))
	n.Propose([]byte("b"))
	before := n.Ready().Committed
	hsBefore := s.HardState()
	if err := s.closeWithoutFlush(); err != nil {
		t.Fatal(err)
	}

	s2, _ := OpenStorage(path)
	defer s2.Close()
	hs := s2.HardState()
	if hs.Term != hsBefore.Term || hs.Vote != hsBefore.Vote {
		t.Fatalf("term/vote lost: before %+v after %+v", hsBefore, hs)
	}
	if hs.Commit >= hsBefore.Commit {
		t.Fatalf("expected the last commit advance to be pending, durable commit %d, in-memory %d", hs.Commit, hsBefore.Commit)
	}
	n2 := raft.NewNode(raft.Config{ID: 1, Peers: []raft.NodeID{1}, ElectionTick: 10, HeartbeatTick: 1, Rand: newRand(2)}, s2)
	var after []raft.Entry
	for i := 0; i < 50 && len(after) < len(before); i++ {
		n2.Tick()
		after = append(after, n2.Ready().Committed...)
	}
	if len(after) < len(before) {
		t.Fatalf("recovered %d committed entries, had %d", len(after), len(before))
	}
	for i := range before {
		if after[i].Index != before[i].Index || string(after[i].Data) != string(before[i].Data) {
			t.Fatalf("entry %d differs: %+v vs %+v", i, after[i], before[i])
		}
	}
}

// A commit-only change does not hit the database until the next Append.
func TestCommitOnlyChangeIsDeferred(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.db")
	s, _ := OpenStorage(path)
	s.SetHardState(raft.HardState{Term: 2, Vote: 1})
	s.Append([]raft.Entry{{Term: 2, Index: 1, Data: []byte("x")}})
	s.SetHardState(raft.HardState{Term: 2, Vote: 1, Commit: 1}) // deferred
	if err := s.closeWithoutFlush(); err != nil {
		t.Fatal(err)
	}
	s2, _ := OpenStorage(path)
	if c := s2.HardState().Commit; c != 0 {
		t.Fatalf("commit-only change was written synchronously (durable commit %d)", c)
	}
	s2.SetHardState(raft.HardState{Term: 2, Vote: 1, Commit: 1})
	s2.Append([]raft.Entry{{Term: 2, Index: 2, Data: []byte("y")}}) // carries it
	if err := s2.closeWithoutFlush(); err != nil {
		t.Fatal(err)
	}
	s3, _ := OpenStorage(path)
	defer s3.Close()
	if c := s3.HardState().Commit; c != 1 {
		t.Fatalf("commit not carried by Append: durable commit %d", c)
	}
}

// Compaction and installed snapshots survive a reopen; covered entries are
// gone from the log table.
func TestSnapshotPersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.db")
	s, _ := OpenStorage(path)
	s.SetHardState(raft.HardState{Term: 2, Vote: 1})
	s.Append([]raft.Entry{{Term: 2, Index: 1, Data: []byte("a")}, {Term: 2, Index: 2, Data: []byte("b")}, {Term: 2, Index: 3, Data: []byte("c")}})
	s.Compact(raft.Snapshot{Index: 2, Term: 2, Data: []byte("state@2")})
	s.closeWithoutFlush()

	s2, err := OpenStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	if sn := s2.Snapshot(); sn.Index != 2 || sn.Term != 2 || string(sn.Data) != "state@2" {
		t.Fatalf("snapshot after reopen: %+v", sn)
	}
	if s2.FirstIndex() != 3 || s2.LastIndex() != 3 || string(s2.Entries(3, 4)[0].Data) != "c" {
		t.Fatalf("log after reopen: first %d last %d", s2.FirstIndex(), s2.LastIndex())
	}
	var rows int
	_ = s2.db.QueryRow(`SELECT COUNT(*) FROM log`).Scan(&rows)
	if rows != 1 {
		t.Fatalf("%d log rows, want 1 (compacted rows deleted)", rows)
	}
	s2.InstallSnapshot(raft.Snapshot{Index: 10, Term: 4, Data: []byte("state@10")})
	s2.closeWithoutFlush()

	s3, _ := OpenStorage(path)
	defer s3.Close()
	if sn := s3.Snapshot(); sn.Index != 10 || s3.FirstIndex() != 11 || s3.LastIndex() != 10 {
		t.Fatalf("after install+reopen: snapshot %+v first %d last %d", sn, s3.FirstIndex(), s3.LastIndex())
	}
	if s3.Term(10) != 4 {
		t.Fatalf("term at snapshot index %d", s3.Term(10))
	}
}
