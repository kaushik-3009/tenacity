package ownership

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/internal/kv"
)

// memMeta is a linearizable in-memory KV (one lock around a state machine).
type memMeta struct {
	mu  sync.Mutex
	sm  *kv.StateMachine
	seq map[uint64]uint64
}

type metaClient struct {
	m  *memMeta
	id uint64
}

func (c metaClient) Do(_ context.Context, op kv.Op) (kv.Result, error) {
	c.m.mu.Lock()
	defer c.m.mu.Unlock()
	c.m.seq[c.id]++
	op.ClientID, op.Seq = c.id, c.m.seq[c.id]
	return c.m.sm.Apply(op), nil
}

type harness struct {
	t      *testing.T
	fences []Fence
	ctrls  map[string]*Controller
	mu     sync.Mutex
	gains  map[string]map[int]uint64 // what each node believes it serves
}

func newHarness(t *testing.T, nodes []string, shards int) *harness {
	m := &memMeta{sm: kv.New(kv.Options{}), seq: map[uint64]uint64{}}
	h := &harness{t: t, fences: make([]Fence, shards), ctrls: map[string]*Controller{}, gains: map[string]map[int]uint64{}}
	for i, name := range nodes {
		name := name
		h.gains[name] = map[int]uint64{}
		h.ctrls[name] = NewController(metaClient{m, uint64(i + 1)}, ControllerConfig{
			Me: name, Peers: nodes, Shards: shards, DeadAfter: 100 * time.Millisecond,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Gain: func(sh int, epoch uint64) error {
				h.mu.Lock()
				defer h.mu.Unlock()
				if !h.fences[sh].Acquire(name, epoch) {
					return fmt.Errorf("fenced at epoch %d", epoch)
				}
				h.gains[name][sh] = epoch
				return nil
			},
			Lose: func(sh int) {
				h.mu.Lock()
				defer h.mu.Unlock()
				delete(h.gains[name], sh)
			},
		})
	}
	return h
}

func (h *harness) round(names ...string) {
	for _, n := range names {
		if err := h.ctrls[n].Round(context.Background()); err != nil {
			h.t.Fatal(err)
		}
	}
}

// servers returns, per shard, the nodes that believe they serve it at the
// storage's current epoch (i.e. whose writes would be accepted).
func (h *harness) servers() map[int][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := map[int][]string{}
	for name, g := range h.gains {
		for sh, e := range g {
			if h.fences[sh].Epoch == e {
				out[sh] = append(out[sh], name)
			}
		}
	}
	return out
}

func TestControllersSplitShardsAndFailOver(t *testing.T) {
	nodes := []string{"1", "2", "3"}
	h := newHarness(t, nodes, 6)
	h.round("1", "2", "3", "1", "2", "3")
	srv := h.servers()
	for sh := 0; sh < 6; sh++ {
		if len(srv[sh]) != 1 {
			t.Fatalf("shard %d served by %v", sh, srv[sh])
		}
	}
	for _, n := range nodes {
		if got := len(h.ctrls[n].Held()); got != 2 {
			t.Fatalf("node %s holds %d shards, want fair share 2", n, got)
		}
	}

	// Node 3 goes silent (dead or partitioned from Raft).
	dead := h.ctrls["3"].Held()
	time.Sleep(150 * time.Millisecond)
	h.round("1", "2") // observe its heartbeat not changing...
	time.Sleep(150 * time.Millisecond)
	h.round("1", "2", "1", "2") // ...and take its shards
	srv = h.servers()
	for sh := range dead {
		if len(srv[sh]) != 1 || srv[sh][0] == "3" {
			t.Fatalf("shard %d after failover served by %v", sh, srv[sh])
		}
	}
	// Node 3 still believes it serves them, but storage has moved on: its
	// writes would be fenced. When it runs again it learns and stops.
	if len(h.gains["3"]) != 2 {
		t.Fatalf("node 3 gains = %v", h.gains["3"])
	}
	h.round("3")
	if len(h.ctrls["3"].Held()) != 0 || len(h.gains["3"]) != 0 {
		t.Fatalf("returning node still serves %v", h.gains["3"])
	}
}

func TestFencedCallbackStopsServing(t *testing.T) {
	h := newHarness(t, []string{"1"}, 2)
	h.round("1")
	if len(h.ctrls["1"].Held()) != 2 {
		t.Fatal("single node did not take all shards")
	}
	h.ctrls["1"].Fenced(0)
	if _, ok := h.ctrls["1"].Held()[0]; ok || len(h.gains["1"]) != 1 {
		t.Fatal("Fenced did not stop serving")
	}
	h.round("1") // record still says it owns shard 0: re-acquire at the same epoch
	if len(h.ctrls["1"].Held()) != 2 {
		t.Fatal("did not resume an owned shard")
	}
}
