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

	"tenacity/internal/kv"
	"tenacity/internal/raft"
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
}

func newCluster(t *testing.T, size int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, dir: t.TempDir(), peers: map[raft.NodeID]string{}, nodes: map[raft.NodeID]*testNode{}}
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
	n, err := Start(Config{ID: id, Peers: c.peers, Dir: c.dir, Tick: 10 * time.Millisecond,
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
