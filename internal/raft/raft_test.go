package raft

import (
	"math/rand/v2"
	"testing"
)

// net is a tiny synchronous network for unit tests: messages are delivered
// immediately unless the destination is cut off.
type net struct {
	nodes   map[NodeID]*Node
	stores  map[NodeID]*MemoryStorage
	cut     map[NodeID]bool
	applied map[NodeID][]Entry
}

func newNet(t *testing.T, n int) *net {
	t.Helper()
	nw := &net{nodes: map[NodeID]*Node{}, stores: map[NodeID]*MemoryStorage{}, cut: map[NodeID]bool{}, applied: map[NodeID][]Entry{}}
	var peers []NodeID
	for i := 1; i <= n; i++ {
		peers = append(peers, NodeID(i))
	}
	for _, id := range peers {
		nw.stores[id] = &MemoryStorage{}
		nw.nodes[id] = NewNode(cfgFor(id, peers, uint64(id)), nw.stores[id])
	}
	return nw
}

func cfgFor(id NodeID, peers []NodeID, seed uint64) Config {
	return Config{ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 1, Rand: rand.New(rand.NewPCG(seed, 7))}
}

// pump delivers messages until the network is quiet.
func (nw *net) pump() {
	for i := 0; i < 10000; i++ {
		var msgs []Message
		for id := NodeID(1); int(id) <= len(nw.nodes); id++ {
			rd := nw.nodes[id].Ready()
			msgs = append(msgs, rd.Messages...)
			nw.applied[id] = append(nw.applied[id], rd.Committed...)
		}
		if len(msgs) == 0 {
			return
		}
		for _, m := range msgs {
			if !nw.cut[m.From] && !nw.cut[m.To] {
				nw.nodes[m.To].Step(m)
			}
		}
	}
	panic("network did not quiesce")
}

func (nw *net) tickAll(n int) {
	for i := 0; i < n; i++ {
		for id := NodeID(1); int(id) <= len(nw.nodes); id++ {
			nw.nodes[id].Tick()
		}
		nw.pump()
	}
}

func (nw *net) leader() *Node {
	var l *Node
	for _, n := range nw.nodes {
		if n.Status().State == Leader && !nw.cut[n.id] {
			l = n
		}
	}
	return l
}

func TestElectsOneLeaderAndReplicates(t *testing.T) {
	nw := newNet(t, 3)
	nw.tickAll(30)
	l := nw.leader()
	if l == nil {
		t.Fatal("no leader elected")
	}
	leaders := 0
	for _, n := range nw.nodes {
		if n.Status().State == Leader {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("%d leaders", leaders)
	}
	idx, _, ok := l.Propose([]byte("x"))
	if !ok {
		t.Fatal("leader rejected proposal")
	}
	nw.tickAll(3) // heartbeats carry the new commit index
	for id, es := range nw.applied {
		last := es[len(es)-1]
		if last.Index != idx || string(last.Data) != "x" {
			t.Fatalf("node %d applied %+v, want index %d data x", id, last, idx)
		}
	}
}

func TestFollowerRejectsProposal(t *testing.T) {
	nw := newNet(t, 3)
	nw.tickAll(30)
	for _, n := range nw.nodes {
		if n.Status().State != Leader {
			if _, _, ok := n.Propose([]byte("x")); ok {
				t.Fatal("follower accepted a proposal")
			}
		}
	}
}

func TestSingleNodeCommitsImmediately(t *testing.T) {
	nw := newNet(t, 1)
	nw.tickAll(25)
	l := nw.leader()
	if l == nil {
		t.Fatal("single node did not elect itself")
	}
	idx, _, _ := l.Propose([]byte("solo"))
	if rd := l.Ready(); len(rd.Committed) == 0 || rd.Committed[len(rd.Committed)-1].Index != idx {
		t.Fatalf("not committed: %+v", rd.Committed)
	}
}

func TestRestartReplaysCommittedLog(t *testing.T) {
	nw := newNet(t, 3)
	nw.tickAll(30)
	l := nw.leader()
	for i := 0; i < 5; i++ {
		l.Propose([]byte{byte('a' + i)})
	}
	nw.tickAll(3)
	var follower NodeID
	for id, n := range nw.nodes {
		if n.Status().State == Follower {
			follower = id
		}
	}
	// "Crash": drop the Node, keep its storage, restart.
	peers := []NodeID{1, 2, 3}
	re := NewNode(cfgFor(follower, peers, 99), nw.stores[follower])
	rd := re.Ready()
	if len(rd.Committed) != len(nw.applied[follower]) {
		t.Fatalf("restart replayed %d entries, had applied %d", len(rd.Committed), len(nw.applied[follower]))
	}
	for i, e := range rd.Committed {
		if e.Index != nw.applied[follower][i].Index || string(e.Data) != string(nw.applied[follower][i].Data) {
			t.Fatalf("replayed entry %d differs", i)
		}
	}
}

// A leader cut off from the majority steps down (CheckQuorum), and the
// majority elects a new leader in a higher term.
func TestPartitionedLeaderStepsDown(t *testing.T) {
	nw := newNet(t, 3)
	nw.tickAll(30)
	old := nw.leader()
	oldTerm := old.Status().Term
	nw.cut[old.id] = true
	nw.tickAll(60)
	if old.Status().State == Leader {
		t.Fatal("isolated leader did not step down")
	}
	nl := nw.leader()
	if nl == nil || nl.id == old.id || nl.Status().Term <= oldTerm {
		t.Fatalf("majority did not elect a newer leader: %+v", nl)
	}
	// While isolated, the old leader keeps timing out and campaigning, so
	// its term inflates (no PreVote). On heal its higher term forces a new
	// election; the cluster must still converge and it must catch up.
	nw.cut[old.id] = false
	nw.tickAll(60)
	nl = nw.leader()
	if nl == nil {
		t.Fatal("no leader after heal")
	}
	idx, _, _ := nl.Propose([]byte("after-heal"))
	nw.tickAll(5)
	if got := nw.applied[old.id]; got[len(got)-1].Index != idx {
		t.Fatalf("old leader did not catch up")
	}
}

// A follower cut off while the leader compacts its log catches up through
// the leader's snapshot, then through normal appends; restarted, it
// restores the snapshot before replaying the entries after it.
func TestLaggingFollowerCatchesUpViaSnapshot(t *testing.T) {
	nw := newNet(t, 3)
	nw.tickAll(30)
	l := nw.leader()
	if l == nil {
		t.Fatal("no leader")
	}
	var lag NodeID
	for id := range nw.nodes {
		if id != l.id {
			lag = id
			break
		}
	}
	nw.cut[lag] = true
	for i := 0; i < 10; i++ {
		l.Propose([]byte{byte('a' + i)})
	}
	nw.tickAll(3)
	snapIdx := l.Status().Commit
	for id, n := range nw.nodes {
		if id != lag && !n.Compact(snapIdx, []byte("state")) {
			t.Fatalf("node %d refused to compact at %d", id, snapIdx)
		}
	}
	if nw.stores[l.id].FirstIndex() != snapIdx+1 {
		t.Fatalf("leader first index %d, want %d", nw.stores[l.id].FirstIndex(), snapIdx+1)
	}
	l.Propose([]byte("after"))
	nw.cut[lag] = false
	var got *Snapshot
	var after []Entry
	for i := 0; i < 10 && (got == nil || len(after) == 0); i++ {
		for id := NodeID(1); int(id) <= len(nw.nodes); id++ {
			nw.nodes[id].Tick()
		}
		for j := 0; j < 100; j++ {
			var msgs []Message
			for id := NodeID(1); int(id) <= len(nw.nodes); id++ {
				rd := nw.nodes[id].Ready()
				msgs = append(msgs, rd.Messages...)
				if id == lag {
					if rd.Snapshot != nil {
						got = rd.Snapshot
					}
					after = append(after, rd.Committed...)
				}
			}
			if len(msgs) == 0 {
				break
			}
			for _, m := range msgs {
				nw.nodes[m.To].Step(m)
			}
		}
	}
	if got == nil || got.Index != snapIdx || string(got.Data) != "state" {
		t.Fatalf("lagging node got snapshot %+v, want index %d", got, snapIdx)
	}
	if len(after) == 0 || after[0].Index != snapIdx+1 || string(after[len(after)-1].Data) != "after" {
		t.Fatalf("entries after the snapshot: %+v", after)
	}
	if c := nw.nodes[lag].Status().Commit; c != l.Status().Commit {
		t.Fatalf("lagging node commit %d, leader %d", c, l.Status().Commit)
	}

	// Restart from storage: snapshot first, then the rest.
	r := NewNode(cfgFor(lag, []NodeID{1, 2, 3}, 99), nw.stores[lag])
	rd := r.Ready()
	if rd.Snapshot == nil || rd.Snapshot.Index != snapIdx {
		t.Fatalf("restart: snapshot %+v, want index %d", rd.Snapshot, snapIdx)
	}
	if len(rd.Committed) > 0 && rd.Committed[0].Index != snapIdx+1 {
		t.Fatalf("restart replays from %d, want %d", rd.Committed[0].Index, snapIdx+1)
	}
}

func TestCompactRefusesUnappliedIndex(t *testing.T) {
	nw := newNet(t, 1)
	nw.tickAll(30)
	n := nw.nodes[1]
	idx, _, _ := n.Propose([]byte("x"))
	if n.Compact(idx, nil) {
		t.Fatal("compacted an entry the state machine has not been given")
	}
	n.Ready()
	if !n.Compact(idx, nil) {
		t.Fatal("refused to compact an applied entry")
	}
	if n.Compact(idx, nil) {
		t.Fatal("compacted twice at the same index")
	}
}
