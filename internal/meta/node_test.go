package meta

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/internal/kv"
	"github.com/kaushik-3009/tenacity/internal/raft"
)

func TestMessageJSONKeepsNoopDistinct(t *testing.T) {
	in := []raft.Message{{Type: raft.MsgApp, Entries: []raft.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1, Data: []byte{}}}}}
	b, _ := json.Marshal(in)
	var out []raft.Message
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if out[0].Entries[0].Data != nil || out[0].Entries[1].Data == nil {
		t.Fatalf("nil/empty data not preserved over JSON: %+v", out[0].Entries)
	}
}

type testNode struct {
	n   *Node
	srv *http.Server
	ln  net.Listener
}

type testCluster struct {
	t     *testing.T
	dir   string
	peers map[raft.NodeID]string
	nodes map[raft.NodeID]*testNode
	// snapEvery is Config.SnapshotEvery for every node (0 = default).
	snapEvery int
}

func newCluster(t *testing.T, size int) *testCluster { return newClusterSnap(t, size, 0) }

func newClusterSnap(t *testing.T, size, snapEvery int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, dir: t.TempDir(), peers: map[raft.NodeID]string{}, nodes: map[raft.NodeID]*testNode{}, snapEvery: snapEvery}
	lns := map[raft.NodeID]net.Listener{}
	for i := 1; i <= size; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[raft.NodeID(i)] = ln
		c.peers[raft.NodeID(i)] = "http://" + ln.Addr().String()
	}
	for id, ln := range lns {
		c.start(id, ln)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.kill(id)
		}
	})
	return c
}

func (c *testCluster) start(id raft.NodeID, ln net.Listener) {
	c.t.Helper()
	if ln == nil {
		var err error
		addr := c.peers[id][len("http://"):]
		for i := 0; i < 50; i++ { // the port was just released; retry briefly
			if ln, err = net.Listen("tcp", addr); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if err != nil {
			c.t.Fatal(err)
		}
	}
	n, err := Start(Config{ID: id, Peers: c.peers, Dir: c.dir, Tick: 10 * time.Millisecond, SnapshotEvery: c.snapEvery,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		c.t.Fatal(err)
	}
	srv := &http.Server{Handler: n.Handler()}
	go srv.Serve(ln)
	c.nodes[id] = &testNode{n: n, srv: srv, ln: ln}
}

func (c *testCluster) kill(id raft.NodeID) {
	tn := c.nodes[id]
	tn.srv.Close()
	tn.n.Close()
	delete(c.nodes, id)
}

func (c *testCluster) leader() raft.NodeID {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for id, tn := range c.nodes {
			if tn.n.Status().State == raft.Leader {
				return id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return 0
}

func do(t *testing.T, n *Node, op kv.Op) kv.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r, err := n.Do(ctx, op)
	if err != nil {
		t.Fatalf("%+v: %v", op, err)
	}
	return r
}

func TestClusterKVSurvivesLeaderLossAndRestart(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	// Every node can serve requests (followers forward to the leader).
	for id, tn := range c.nodes {
		do(t, tn.n, kv.Op{Type: kv.Append, Key: "log", Value: fmt.Sprintf("%d,", id)})
	}
	var follower raft.NodeID
	for id := range c.nodes {
		if id != l {
			follower = id
		}
	}
	if r := do(t, c.nodes[follower].n, kv.Op{Type: kv.Get, Key: "log"}); len(r.Value) != 6 {
		t.Fatalf("log = %q", r.Value)
	}

	c.kill(l)
	if r := do(t, c.nodes[follower].n, kv.Op{Type: kv.CAS, Key: "owner", Expect: "", Value: "x@1"}); !r.OK {
		t.Fatalf("cas after leader loss: %+v", r)
	}
	if nl := c.leader(); nl == l {
		t.Fatal("dead node still leader")
	}

	// The old leader restarts from its durable log and catches up.
	c.start(l, nil)
	deadline := time.Now().Add(10 * time.Second)
	for {
		r := do(t, c.nodes[l].n, kv.Op{Type: kv.Get, Key: "owner"})
		if r.Value == "x@1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node reads owner = %q", r.Value)
		}
	}
}

// Many concurrent clients through different nodes: every append lands once.
func TestClusterConcurrentAppendsExactlyOnce(t *testing.T) {
	c := newCluster(t, 3)
	c.leader()
	const per = 20
	errs := make(chan error, len(c.nodes))
	for id, tn := range c.nodes {
		go func(id raft.NodeID, n *Node) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for i := 0; i < per; i++ {
				if _, err := n.Do(ctx, kv.Op{Type: kv.Append, Key: "k", Value: "."}); err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}(id, tn.n)
	}
	for range c.nodes {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	for _, tn := range c.nodes {
		if r := do(t, tn.n, kv.Op{Type: kv.Get, Key: "k"}); len(r.Value) != per*len(c.nodes) {
			t.Fatalf("appends = %d, want %d", len(r.Value), per*len(c.nodes))
		}
		break
	}
}

// With frequent compaction, a follower that was down while the others
// compacted catches up via a snapshot sent over HTTP, keeps client
// sessions (a retried request does not execute twice), and restarts from
// its own snapshot.
func TestClusterFollowerCatchesUpViaSnapshot(t *testing.T) {
	c := newClusterSnap(t, 3, 5)
	l := c.leader()
	var down raft.NodeID
	for id := range c.nodes {
		if id != l {
			down = id
			break
		}
	}
	c.kill(down)
	for i := 0; i < 30; i++ {
		do(t, c.nodes[l].n, kv.Op{Type: kv.Append, Key: "k", Value: "."})
	}
	c.start(down, nil)
	want := c.nodes[l].n.Status().Commit
	deadline := time.Now().Add(10 * time.Second)
	for c.nodes[down].n.Status().Commit < want {
		if time.Now().After(deadline) {
			t.Fatalf("restarted follower stuck at commit %d, want %d", c.nodes[down].n.Status().Commit, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Stop it to read its state without racing its run loop.
	n := c.nodes[down].n
	c.kill(down)
	if n.st.Snapshot().Index == 0 {
		t.Fatal("follower caught up without a snapshot (test did not exercise snapshots)")
	}
	if got := n.sm.Read("k"); len(got) != 30 {
		t.Fatalf("follower state after snapshot: %d appends, want 30", len(got))
	}

	// Restart from its own snapshot and log.
	c.start(down, nil)
	if r := do(t, c.nodes[down].n, kv.Op{Type: kv.Get, Key: "k"}); len(r.Value) != 30 {
		t.Fatalf("after restart: %d appends", len(r.Value))
	}
}
