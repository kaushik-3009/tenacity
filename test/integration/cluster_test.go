package integration

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/examples"
	"github.com/kaushik-3009/tenacity/internal/cluster"
	"github.com/kaushik-3009/tenacity/internal/raft"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/internal/verify"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/worker"
)

type clusterNode struct {
	n      *cluster.Node
	srv    *http.Server
	url    string
	cancel context.CancelFunc // its worker
	done   chan struct{}
}

func startCluster(t *testing.T, size, shards int) (map[raft.NodeID]*clusterNode, string, worker.Options) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	peers := map[raft.NodeID]string{}
	lns := map[raft.NodeID]net.Listener{}
	for i := 1; i <= size; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[raft.NodeID(i)], peers[raft.NodeID(i)] = ln, "http://"+ln.Addr().String()
	}
	scfg := server.DefaultConfig()
	scfg.PollTimeout = time.Second
	scfg.ReaperInterval = 100 * time.Millisecond
	scfg.WorkflowTaskRetry = api.RetryPolicy{InitialInterval: 50 * time.Millisecond, MaximumInterval: 200 * time.Millisecond}
	nodes := map[raft.NodeID]*clusterNode{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id, ln := range lns {
		wg.Add(1)
		go func(id raft.NodeID, ln net.Listener) { // concurrent start: also exercises shared dir creation
			defer wg.Done()
			n, err := cluster.Start(cluster.Config{ID: id, Peers: peers, DataDir: dir, Shards: shards, Synchronous: "FULL",
				Server: scfg, MetaTick: 10 * time.Millisecond, OwnershipInterval: 100 * time.Millisecond,
				DeadAfter: 600 * time.Millisecond, Logger: quiet})
			if err != nil {
				t.Error(err)
				return
			}
			srv := &http.Server{Handler: n.Handler}
			go srv.Serve(ln)
			cn := &clusterNode{n: n, srv: srv, url: peers[id]}
			ctx, cancel := context.WithCancel(context.Background())
			cn.cancel, cn.done = cancel, make(chan struct{})
			w := worker.New(client.New(cn.url), worker.Options{TaskQueue: "default", WorkerID: fmt.Sprintf("w%d", id), Logger: quiet})
			examples.Register(w)
			go func() { _ = w.Run(ctx); close(cn.done) }()
			mu.Lock()
			nodes[id] = cn
			mu.Unlock()
		}(id, ln)
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	t.Cleanup(func() {
		for id := range nodes {
			killNode(nodes, id)
		}
	})
	return nodes, dir, worker.Options{}
}

func killNode(nodes map[raft.NodeID]*clusterNode, id raft.NodeID) {
	cn := nodes[id]
	cn.cancel()
	cn.srv.Close()
	<-cn.done
	cn.n.Close()
	delete(nodes, id)
}

// waitServed waits until every shard is served by exactly one live node.
func waitServed(t *testing.T, nodes map[raft.NodeID]*clusterNode, shards int) map[int]raft.NodeID {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		by := map[int]raft.NodeID{}
		ok := true
		for id, cn := range nodes {
			for sh := range cn.n.Ctrl.Held() {
				if _, dup := by[sh]; dup {
					ok = false
				}
				by[sh] = id
			}
		}
		if ok && len(by) == shards {
			return by
		}
		if time.Now().After(deadline) {
			t.Fatalf("shards not served exactly once: %v", by)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func startAndWait(t *testing.T, c *client.Client, ids []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, id := range ids {
		for {
			_, err := c.StartWorkflow(ctx, id, "Greeting", "default", id)
			if err == nil || api.IsCode(err, api.CodeAlreadyStarted) {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("start %s: %v", id, err)
			}
			time.Sleep(100 * time.Millisecond) // e.g. unavailable during failover
		}
	}
	for _, id := range ids {
		info, err := c.WaitForClose(ctx, id, 20*time.Millisecond)
		if err != nil || info.Status != api.StatusCompleted {
			t.Fatalf("%s: %v %+v", id, err, info)
		}
	}
}

func TestClusterFailover(t *testing.T) {
	const shards = 4
	nodes, dir, _ := startCluster(t, 3, shards)
	before := waitServed(t, nodes, shards)

	// Started through node 1: requests for other nodes' shards are forwarded.
	var first []string
	for i := 0; i < 20; i++ {
		first = append(first, fmt.Sprintf("before-%d", i))
	}
	startAndWait(t, client.New(nodes[1].url), first)

	// Kill the owner of shard 0; start more work through a survivor.
	victim := before[0]
	killNode(nodes, victim)
	var survivor *clusterNode
	for _, cn := range nodes {
		survivor = cn
		break
	}
	killedAt := time.Now()
	after := waitServed(t, nodes, shards)
	t.Logf("node %d killed; all %d shards served again after %v (%v -> %v)", victim, shards, time.Since(killedAt).Round(time.Millisecond), before, after)
	var second []string
	for i := 0; i < 20; i++ {
		second = append(second, fmt.Sprintf("after-%d", i))
	}
	startAndWait(t, client.New(survivor.url), second)

	// Offline check of every history (invariants + replay) on fresh handles.
	ss, _, err := store.OpenCluster(dir, 0, store.SQLiteOptions{Synchronous: "FULL"})
	if err != nil {
		t.Fatal(err)
	}
	defer store.CloseAll(ss)
	w := worker.New(nil, worker.Options{})
	examples.Register(w)
	rep, err := verify.Check(context.Background(), store.AsStores(ss), verify.Options{Workflows: w.WorkflowFuncs()})
	if err != nil {
		t.Fatal(err)
	}
	if !rep.OK() || rep.ByStatus[api.StatusCompleted] != 40 {
		t.Fatalf("verify: %+v", rep)
	}
	// The dead node's shards were re-acquired at a higher epoch.
	for sh, owner := range before {
		e, o, _ := ss[sh].Ownership(context.Background())
		if owner == victim && (o == cluster.Name(victim) || e < 2) {
			t.Fatalf("shard %d still at epoch %d owner %s", sh, e, o)
		}
	}
}
