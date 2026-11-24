package worker

import (
	"context"
	"strings"
	"sync"

	"github.com/kaushik-3009/tenacity/sdk/client"
)

// Group is one Worker per server node, for cluster mode: a node dispatches
// only tasks of the shards it serves, so a worker must poll every node.
// Each member's client lists its own node first and the others after it,
// so completions and heartbeats fail over if that node dies.
type Group []*Worker

// NewGroup builds a Group for a comma-separated list of node URLs (a single
// URL gives a one-member group, i.e. a normal worker). register is called
// on every member; all members share opts (and so the worker ID).
func NewGroup(servers string, opts Options, register func(*Worker)) Group {
	bases := client.Bases(servers)
	g := make(Group, 0, len(bases))
	for i := range bases {
		rotated := append(append([]string{}, bases[i:]...), bases[:i]...)
		w := New(client.New(strings.Join(rotated, ",")), opts)
		if i > 0 && g[0].cache != nil {
			// One sticky cache for the group: members share a WorkerID, so the
			// server cannot tell which member holds a run (ADR-0023).
			w.cache, w.shared, g[0].shared = g[0].cache, true, true
		}
		register(w)
		g = append(g, w)
	}
	return g
}

// Run runs every member until ctx is done.
func (g Group) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	errs := make([]error, len(g))
	for i, w := range g {
		wg.Add(1)
		go func(i int, w *Worker) {
			defer wg.Done()
			errs[i] = w.Run(ctx)
		}(i, w)
	}
	wg.Wait()
	if len(g) > 1 && g[0].cache != nil {
		g[0].cache.closeAll()
	}
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
