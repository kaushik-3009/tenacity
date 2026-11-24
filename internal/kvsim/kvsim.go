// Package kvsim runs the replicated KV (internal/kv) on Raft inside the
// deterministic simulator, with clients that time out, retry and get
// redirected, and then checks the recorded client history for
// linearizability (internal/linz).
//
// What it tests end to end: Raft safety (the simulator's own checks), that
// retried requests execute exactly once (client sessions), and that every
// completed operation, reads included, is linearizable even across crashes,
// partitions, leader changes, message loss and duplication.
package kvsim

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"sort"

	"github.com/kaushik-3009/tenacity/internal/kv"
	"github.com/kaushik-3009/tenacity/internal/linz"
	"github.com/kaushik-3009/tenacity/internal/raft"
	"github.com/kaushik-3009/tenacity/internal/raftsim"
)

// Config of one run.
type Config struct {
	Sim          raftsim.Config
	Clients      int
	OpsPerClient int // cap; clients stop issuing when the fault phase ends
	Keys         int
	OpRate       float64 // per-step probability that an idle client issues its next op
	Timeout      int     // steps before a client retries (possibly at another node)

	// Workload decides what clients do; nil = random get/put/append/cas
	// on Keys keys, OpsPerClient each, at OpRate.
	Workload func(Config) Workload

	// Negative controls (must be caught by the checks):
	NoDedup          bool // state machine executes retried requests again
	LeaderLocalReads bool // a node that believes it is leader answers Get from local state
}

// DefaultConfig: the raft DefaultConfig plus a moderate client load.
func DefaultConfig(seed uint64) Config {
	return Config{Sim: raftsim.DefaultConfig(seed), Clients: 4, OpsPerClient: 25, Keys: 2, OpRate: 0.05, Timeout: 40}
}

// SwarmConfig: a per-seed random fault profile (raftsim.SwarmConfig) and a
// per-seed random client load.
func SwarmConfig(seed uint64) Config {
	r := rand.New(rand.NewPCG(seed, 0x6b76))
	return Config{
		Sim:          raftsim.SwarmConfig(seed),
		Clients:      2 + r.IntN(5),
		OpsPerClient: 10 + r.IntN(31),
		Keys:         1 + r.IntN(4),
		OpRate:       0.01 + r.Float64()*0.2,
		Timeout:      15 + r.IntN(80),
	}
}

// Stats of the client layer.
type Stats struct {
	Ops          int // completed operations (all of them, when no violation)
	Retries      int // client resends after a timeout or redirect
	Redirects    int // "not leader" replies
	DupCommits   int // retried requests that committed again and were deduplicated
	MaxHistoryOp int // largest per-key partition checked
}

// Result of a run.
type Result struct {
	raftsim.Result
	KV      Stats
	History []linz.Operation
	Explain string // linearizability failure report, if any
	// Workload: counters from workloads that implement Stats() map[string]int.
	Workload map[string]int
}

type message struct {
	at, seq  int
	toNode   raft.NodeID // request if non-zero
	toClient int
	op       kv.Op
	res      kv.Result
	redirect bool
	hint     raft.NodeID
}

type client struct {
	id       int
	seq      uint64
	pending  *kv.Op
	hist     int // index into history of the pending op
	target   raft.NodeID
	deadline int
}

// driver implements raftsim.Driver.
type driver struct {
	cfg     Config
	clients []*client
	sms     map[raft.NodeID]*kv.StateMachine
	applied map[raft.NodeID]int
	waiters map[raft.NodeID]map[uint64]uint64 // node -> client -> seq awaiting reply
	net     []message
	nseq    int
	clock   int64 // global event counter: real-time order for the history
	hist    []linz.Operation
	stats   Stats
	wl      Workload
}

// Run executes one simulation and checks linearizability.
func Run(cfg Config) Result {
	d := &driver{cfg: cfg, sms: map[raft.NodeID]*kv.StateMachine{}, applied: map[raft.NodeID]int{},
		waiters: map[raft.NodeID]map[uint64]uint64{}}
	for i := 1; i <= cfg.Clients; i++ {
		d.clients = append(d.clients, &client{id: i})
	}
	if cfg.Workload != nil {
		d.wl = cfg.Workload(cfg)
	} else {
		d.wl = &randomWorkload{cfg: cfg, issued: make([]int, cfg.Clients+1)}
	}
	for i := 1; i <= cfg.Sim.Nodes; i++ {
		d.reset(raft.NodeID(i))
	}
	res := Result{Result: raftsim.New(cfg.Sim, d).Run()}
	res.History = d.hist
	if len(res.Violations) == 0 {
		// Every operation completed (the liveness phase waits for Done), so
		// the history is complete and can be checked as is.
		m := kv.Model()
		for _, p := range m.Partition(d.hist) {
			d.stats.MaxHistoryOp = max(d.stats.MaxHistoryOp, len(p))
		}
		if lr := linz.Check(m, d.hist); !lr.OK {
			res.Violations = append(res.Violations, raftsim.Violation{Seed: cfg.Sim.Seed, Kind: "Linearizability",
				Detail: fmt.Sprintf("%d-op history on key %q is not linearizable", len(lr.Bad), lr.Bad[0].Input.(kv.Op).Key)})
			res.Explain = lr.Explain(m)
		}
		res.Violations = append(res.Violations, d.wl.Check()...)
		// Every committed entry beyond the first copy of a request is a
		// deduplicated retry (measured on node 1, which has replayed the log).
		d.stats.DupCommits = d.applied[1] - d.sms[1].Executed
	}
	d.stats.Ops = len(d.hist)
	res.KV = d.stats
	if st, ok := d.wl.(interface{ Stats() map[string]int }); ok {
		res.Workload = st.Stats()
	}
	return res
}

func (d *driver) reset(n raft.NodeID) {
	d.sms[n] = kv.New(kv.Options{DisableDedup: d.cfg.NoDedup})
	d.applied[n] = 0
	d.waiters[n] = map[uint64]uint64{}
}

func (d *driver) tick() int64 { d.clock++; return d.clock }

func (d *driver) send(s *raftsim.Sim, m message) {
	c := s.Config()
	if s.FaultsActive() && s.Rand().Float64() < c.DropRate {
		return
	}
	d.nseq++
	m.at, m.seq = s.Now+c.MinDelay+s.Rand().IntN(c.MaxDelay-c.MinDelay+1), d.nseq
	d.net = append(d.net, m)
}

// debugHook, if set (tests only), is called at the start of every step.
var debugHook func(*raftsim.Sim, *driver)

func (d *driver) Step(s *raftsim.Sim) {
	if debugHook != nil {
		debugHook(s, d)
	}
	var due, rest []message
	for _, m := range d.net {
		if m.at <= s.Now {
			due = append(due, m)
		} else {
			rest = append(rest, m)
		}
	}
	d.net = rest
	sort.Slice(due, func(i, j int) bool {
		if due[i].at != due[j].at {
			return due[i].at < due[j].at
		}
		return due[i].seq < due[j].seq
	})
	for _, m := range due {
		if m.toNode != 0 {
			d.serve(s, m)
		} else {
			d.receive(s, m)
		}
	}
	d.wl.Step(s)
	for _, c := range d.clients {
		switch {
		case c.pending != nil && s.Now >= c.deadline:
			d.stats.Retries++
			if c.target == 0 || s.Rand().IntN(2) == 0 {
				c.target = raft.NodeID(1 + s.Rand().IntN(len(s.Peers())))
			}
			d.request(s, c)
		case c.pending == nil:
			if op, ok := d.wl.Next(s, c.id); ok {
				d.issue(s, c, op)
			}
		}
	}
}

func (d *driver) issue(s *raftsim.Sim, c *client, op kv.Op) {
	c.seq++
	op.ClientID, op.Seq = uint64(c.id), c.seq
	c.pending = &op
	c.hist = len(d.hist)
	d.hist = append(d.hist, linz.Operation{ClientID: c.id, Input: op, Call: d.tick()})
	if c.target == 0 {
		c.target = raft.NodeID(1 + s.Rand().IntN(len(s.Peers())))
	}
	d.request(s, c)
}

func (d *driver) request(s *raftsim.Sim, c *client) {
	c.deadline = s.Now + d.cfg.Timeout
	d.send(s, message{toNode: c.target, toClient: c.id, op: *c.pending})
}

// serve handles a request arriving at a node.
func (d *driver) serve(s *raftsim.Sim, m message) {
	n := s.Node(m.toNode)
	if n == nil {
		return // node down: the client will time out
	}
	st := n.Status()
	reply := message{toClient: m.toClient, op: m.op}
	if d.cfg.LeaderLocalReads && m.op.Type == kv.Get && st.State == raft.Leader {
		reply.res = kv.Result{Value: d.sms[m.toNode].Read(m.op.Key), OK: true}
		d.send(s, reply)
		return
	}
	if _, _, ok := n.Propose(kv.Encode(m.op)); !ok {
		reply.redirect, reply.hint = true, st.Lead
		d.send(s, reply)
		return
	}
	d.waiters[m.toNode][m.op.ClientID] = m.op.Seq
}

// receive handles a reply arriving at a client.
func (d *driver) receive(s *raftsim.Sim, m message) {
	c := d.clients[m.toClient-1]
	if c.pending == nil || m.op.Seq != c.pending.Seq {
		return // reply to an earlier attempt that already completed
	}
	if m.redirect {
		d.stats.Redirects++
		c.target = m.hint
		c.deadline = s.Now + 1 + s.Rand().IntN(3) // retry soon, at the hinted leader
		return
	}
	h := &d.hist[c.hist]
	h.Output, h.Return = m.res, d.tick()
	c.pending = nil
	d.wl.Completed(s, c.id, m.op, m.res)
}

func (d *driver) Apply(s *raftsim.Sim, node raft.NodeID, e raft.Entry) {
	if e.Data == nil {
		return // leader's no-op
	}
	op, err := kv.Decode(e.Data)
	if err != nil {
		panic(fmt.Sprintf("kvsim: undecodable entry %d: %v", e.Index, err))
	}
	d.applied[node]++
	r := d.sms[node].Apply(op)
	if seq, ok := d.waiters[node][op.ClientID]; ok && seq == op.Seq {
		delete(d.waiters[node], op.ClientID)
		d.send(s, message{toClient: int(op.ClientID), op: op, res: r})
	}
}

// Restart: a restarted node lost its state machine and waiters; Raft
// restores its snapshot and replays the committed log after it.
func (d *driver) Restart(s *raftsim.Sim, node raft.NodeID) { d.reset(node) }

// Snapshot: the KV state plus the applied-entry counter (for DupCommits).
func (d *driver) Snapshot(s *raftsim.Sim, node raft.NodeID) []byte {
	b := binary.LittleEndian.AppendUint64(nil, uint64(d.applied[node]))
	return append(b, d.sms[node].Snapshot()...)
}

func (d *driver) Restore(s *raftsim.Sim, node raft.NodeID, data []byte) {
	d.applied[node] = int(binary.LittleEndian.Uint64(data))
	if err := d.sms[node].Restore(data[8:]); err != nil {
		panic(fmt.Sprintf("kvsim: node %d: %v", node, err))
	}
}

func (d *driver) Done(s *raftsim.Sim) bool {
	for _, c := range d.clients {
		if c.pending != nil {
			return false
		}
	}
	return d.wl.Done(s)
}
