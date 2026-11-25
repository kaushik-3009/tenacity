// Package cluster wires one Tenacity server node in cluster mode
// (ADR-0014): the metadata Raft node (internal/meta), the ownership
// controller (internal/ownership) and the history/matching service
// (internal/server) over shard files shared by all nodes on one machine.
//
// One HTTP listener per node serves the public API (forwarding requests
// for shards owned elsewhere), the Raft transport (/raft/msg) and the
// metadata KV endpoint (/meta/op).
package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/meta"
	"github.com/kaushik-3009/tenacity/internal/ownership"
	"github.com/kaushik-3009/tenacity/internal/raft"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// Config of one node.
type Config struct {
	ID          raft.NodeID
	Peers       map[raft.NodeID]string // node ID -> base URL (http://host:port), all nodes
	DataDir     string                 // shared by all nodes: shard files + one meta-<id>.db per node
	Shards      int                    // shard count when creating DataDir (fixed afterwards)
	Synchronous string                 // SQLite synchronous pragma (default FULL)
	Server      server.Config

	MetaTick          time.Duration // default 50ms
	OwnershipInterval time.Duration // default 500ms
	DeadAfter         time.Duration // default 3s
	Logger            *slog.Logger
}

// Node is a running cluster node. Serve Handler on the address in Peers[ID].
type Node struct {
	Svc     *server.Service
	Meta    *meta.Node
	Ctrl    *ownership.Controller
	Handler http.Handler

	stores []*store.SQLite
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Name is the ownership name of a node ID.
func Name(id raft.NodeID) string { return strconv.FormatUint(uint64(id), 10) }

// Start opens the shared data dir, starts the metadata node, the service
// loops and the ownership controller. No shard is served until the
// controller acquires it.
func Start(cfg Config) (*Node, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Synchronous == "" {
		cfg.Synchronous = "FULL"
	}
	log := cfg.Logger.With("node", cfg.ID)
	stores, cm, err := store.OpenCluster(cfg.DataDir, cfg.Shards, store.SQLiteOptions{Synchronous: cfg.Synchronous, RequireFence: true})
	if err != nil {
		return nil, err
	}
	mn, err := meta.Start(meta.Config{ID: cfg.ID, Peers: cfg.Peers, Dir: cfg.DataDir, Tick: cfg.MetaTick, Logger: log})
	if err != nil {
		store.CloseAll(stores)
		return nil, err
	}
	scfg := cfg.Server
	scfg.Logger = log
	svc := server.New(store.AsStores(stores), clock.Real{}, scfg)

	n := &Node{Svc: svc, Meta: mn, stores: stores}
	me := Name(cfg.ID)
	var ids []raft.NodeID
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var names []string
	byName := map[string]string{}
	for _, id := range ids {
		names = append(names, Name(id))
		byName[Name(id)] = cfg.Peers[id]
	}

	ctx, cancel := context.WithCancel(context.Background())
	n.cancel = cancel
	n.Ctrl = ownership.NewController(mn, ownership.ControllerConfig{
		Me: me, Peers: names, Shards: cm.NumShards, Interval: cfg.OwnershipInterval, DeadAfter: cfg.DeadAfter, Logger: log,
		Gain: func(shard int, epoch uint64) error {
			actx, c := context.WithTimeout(ctx, 10*time.Second)
			defer c()
			if err := stores[shard].Acquire(actx, me, epoch); err != nil {
				return err
			}
			log.Info("serving shard", "shard", shard, "epoch", epoch)
			return svc.SetServing(actx, shard, true)
		},
		Lose: func(shard int) {
			log.Info("stopped serving shard", "shard", shard)
			_ = svc.SetServing(ctx, shard, false)
		},
	})
	svc.EnableCluster(n.Ctrl.Fenced)

	ownerURL := func(shard int) string {
		rec := n.Ctrl.Owner(shard)
		if rec.Owner == "" || rec.Owner == me {
			return ""
		}
		return byName[rec.Owner]
	}
	mux := http.NewServeMux()
	mh := mn.Handler()
	mux.Handle("/raft/", mh)
	mux.Handle("/meta/", mh)
	mux.HandleFunc("GET /v1/admin/ownership", func(w http.ResponseWriter, r *http.Request) {
		st := mn.Status()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.OwnershipStatus{Node: me, Held: n.Ctrl.Held(), RaftState: st.State.String(), RaftTerm: st.Term, RaftLeader: Name(st.Lead)})
	})
	mux.Handle("/", server.ClusterHandler(svc.Handler(), ownerURL))
	n.Handler = mux

	for _, run := range []func(context.Context){svc.RunReaper, svc.RunTaskScanner, svc.RunTimers, svc.RunRetention, svc.RunTransfers, n.Ctrl.Run} {
		n.wg.Add(1)
		go func(run func(context.Context)) {
			defer n.wg.Done()
			run(ctx)
		}(run)
	}
	log.Info("cluster node started", "peers", cfg.Peers, "shards", cm.NumShards)
	return n, nil
}

// Close stops the node's loops, the metadata node and the stores. (A node
// that dies without Close is the case the design is for; Close is for
// tests and clean shutdown.)
func (n *Node) Close() error {
	n.cancel()
	n.wg.Wait()
	err := n.Meta.Close()
	store.CloseAll(n.stores)
	return err
}

// ParsePeers parses "1=127.0.0.1:7201,2=127.0.0.1:7202" into base URLs.
func ParsePeers(s string) (map[raft.NodeID]string, error) {
	out := map[raft.NodeID]string{}
	for _, part := range splitNonEmpty(s, ',') {
		kv := splitNonEmpty(part, '=')
		if len(kv) != 2 {
			return nil, fmt.Errorf("bad peer %q (want id=host:port)", part)
		}
		id, err := strconv.ParseUint(kv[0], 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("bad peer id %q", kv[0])
		}
		addr := kv[1]
		if len(addr) < 7 || addr[:7] != "http://" {
			addr = "http://" + addr
		}
		out[raft.NodeID(id)] = addr
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no peers")
	}
	return out, nil
}

func splitNonEmpty(s string, sep byte) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == sep {
			if i > start {
				out = append(out, s[start:i])
			}
			start = i + 1
		}
	}
	return out
}
