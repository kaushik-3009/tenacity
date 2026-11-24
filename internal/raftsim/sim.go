// Package raftsim runs Raft under a deterministic, seeded simulation in the
// style of FoundationDB / TigerBeetle: one PRNG drives the network (delay,
// loss, duplication, partitions), node crashes and restarts (storage
// survives, memory does not), per-node clock rates, and client load.
// Given a seed, a run is exactly reproducible (verified by a trace hash).
//
// After every step the simulator checks Raft's safety properties (paper,
// Figure 3): Election Safety, Leader Append-Only, Log Matching, Leader
// Completeness and State Machine Safety. After the fault phase it heals
// everything and checks liveness: a new proposal must commit everywhere.
package raftsim

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"sort"

	"github.com/kaushik-3009/tenacity/internal/raft"
)

// Config describes one simulated run.
type Config struct {
	Seed  uint64
	Nodes int // 3 or 5 typically
	Steps int // fault-phase length in ticks

	ElectionTick, HeartbeatTick int

	// Network: each message is delayed U[MinDelay, MaxDelay] ticks, then
	// dropped with DropRate; duplicated with DupRate (with its own delay).
	MinDelay, MaxDelay int
	DropRate, DupRate  float64

	// Per-step fault probabilities.
	PCrash     float64 // crash one random up node
	PRestart   float64 // restart one random down node
	PPartition float64 // install a random partition
	PHeal      float64 // remove the partition
	// PCrashLeader: crash the current leader (targets leader-churn bugs
	// such as Figure 8 that random crashes rarely hit).
	PCrashLeader float64
	// MaxEntriesPerMsg bounds replication batches (small values leave long
	// divergent suffixes on followers). 0 = 64.
	MaxEntriesPerMsg int

	// ClockSkew: each node ticks once every 1..3 steps (fixed per node per
	// incarnation), so timers run at different rates.
	ClockSkew bool

	// ProposeRate: per-step probability that the believed leader gets a
	// raw proposal (ignored when a Driver is set).
	ProposeRate float64

	// HealSteps bounds the liveness phase.
	HealSteps int

	// SnapshotEvery: a node compacts its log once it has applied this many
	// entries past its last snapshot (0 = never). Small values force
	// leaders to send snapshots to lagging and restarted followers.
	SnapshotEvery int
}

// DefaultConfig is a moderately hostile configuration.
func DefaultConfig(seed uint64) Config {
	return Config{
		Seed: seed, Nodes: 5, Steps: 2000, ElectionTick: 10, HeartbeatTick: 1,
		MinDelay: 1, MaxDelay: 4, DropRate: 0.05, DupRate: 0.02,
		PCrash: 0.004, PRestart: 0.02, PPartition: 0.003, PHeal: 0.01,
		ClockSkew: true, ProposeRate: 0.2, HealSteps: 2000, SnapshotEvery: 25,
	}
}

// Violation is a broken property.
type Violation struct {
	Seed   uint64
	Step   int
	Kind   string
	Detail string
}

func (v Violation) String() string {
	return fmt.Sprintf("seed=%d step=%d %s: %s", v.Seed, v.Step, v.Kind, v.Detail)
}

// Stats summarise a run.
type Stats struct {
	Delivered, Dropped, Duplicated int
	Crashes, Restarts, Partitions  int
	Elections                      int // distinct (term, leader) pairs observed
	Committed                      int // highest committed index
	MaxTerm                        uint64
	HealStepsToConverge            int // -1 if it never converged
	Snapshots                      int // log compactions
	SnapshotsInstalled             int // snapshots a node received from a leader or restored on restart
}

// Result of a run.
type Result struct {
	Violations []Violation
	Stats      Stats
	TraceHash  uint64
}

// Driver lets a higher layer (e.g. a replicated KV with clients) run on top
// of the simulation. All calls happen on the simulator's single thread.
type Driver interface {
	// Step is called once per step with the up nodes (nil = down).
	Step(s *Sim)
	// Apply is called for every committed entry each node returns.
	Apply(s *Sim, node raft.NodeID, e raft.Entry)
	// Restart is called when a node restarts (its volatile state is gone).
	Restart(s *Sim, node raft.NodeID)
	// Done reports whether the liveness phase may stop (all work finished).
	Done(s *Sim) bool
	// Snapshot returns node's state machine state (it has applied every
	// entry up to its current applied index) for log compaction.
	Snapshot(s *Sim, node raft.NodeID) []byte
	// Restore replaces node's state machine state with a snapshot's.
	Restore(s *Sim, node raft.NodeID, data []byte)
}

type envelope struct {
	at  int
	seq int
	msg raft.Message
}

type simNode struct {
	id        raft.NodeID
	st        *raft.MemoryStorage
	node      *raft.Node // nil while down
	tickEvery int
	wasLeader bool
	applied   uint64
	// state: a running digest of every entry applied, the simulator's own
	// state machine. Snapshots carry it, so an installed snapshot can be
	// checked against what other nodes had at that index.
	state uint64
}

// Sim is one simulation.
type Sim struct {
	cfg      Config
	rng      *rand.Rand
	Now      int
	nodes    []*simNode
	peers    []raft.NodeID
	inflight []envelope
	seq      int
	group    map[raft.NodeID]int // partition side; nil = no partition
	faults   bool                // false during the liveness phase
	driver   Driver

	// checker state
	leaderOf  map[uint64]raft.NodeID // term -> leader
	committed map[uint64]entryID     // index -> (term, data digest), from any node's Ready
	// commitTerm: lowest current term of any node when it applied the index.
	// Never below the term in which the entry was really committed (a node
	// learns of a commit from a leader of that term or later), so checking
	// leaders only against entries with commitTerm < their term is sound.
	commitTerm map[uint64]uint64
	// stateAt: the state digest of the first node that reached each applied
	// index; every node (and every snapshot) at that index must match.
	stateAt   map[uint64]uint64
	maxCommit uint64
	viol      []Violation
	hash      uint64
	stats     Stats
}

type entryID struct {
	term   uint64
	digest uint64
}

func digest(b []byte) uint64 {
	if b == nil {
		return 0
	}
	h := fnv.New64a()
	h.Write([]byte{1})
	h.Write(b)
	return h.Sum64()
}

// New builds a simulation (driver may be nil).
func New(cfg Config, d Driver) *Sim {
	s := &Sim{
		cfg: cfg, rng: rand.New(rand.NewPCG(cfg.Seed, 0x5eed)), driver: d, faults: true,
		leaderOf: map[uint64]raft.NodeID{}, committed: map[uint64]entryID{}, commitTerm: map[uint64]uint64{},
		stateAt: map[uint64]uint64{}, hash: 14695981039346656037,
	}
	for i := 1; i <= cfg.Nodes; i++ {
		s.peers = append(s.peers, raft.NodeID(i))
	}
	for _, id := range s.peers {
		sn := &simNode{id: id, st: &raft.MemoryStorage{}}
		s.nodes = append(s.nodes, sn)
		s.start(sn)
	}
	return s
}

// Rand exposes the simulation PRNG to drivers (keeps runs deterministic).
func (s *Sim) Rand() *rand.Rand { return s.rng }

// Config returns the run's configuration.
func (s *Sim) Config() Config { return s.cfg }

// FaultsActive is false during the liveness (healed) phase; drivers use it
// to stop injecting their own faults (e.g. client message loss).
func (s *Sim) FaultsActive() bool { return s.faults }

// Node returns the live node with id, or nil if it is down.
func (s *Sim) Node(id raft.NodeID) *raft.Node { return s.nodes[id-1].node }

// Peers returns all node IDs.
func (s *Sim) Peers() []raft.NodeID { return s.peers }

// Leader returns some up node that believes it is leader, or 0.
func (s *Sim) Leader() raft.NodeID {
	var best raft.NodeID
	var bestTerm uint64
	for _, sn := range s.nodes {
		if sn.node != nil {
			if st := sn.node.Status(); st.State == raft.Leader && st.Term >= bestTerm {
				best, bestTerm = sn.id, st.Term
			}
		}
	}
	return best
}

func (s *Sim) start(sn *simNode) {
	cfg := raft.Config{
		ID: sn.id, Peers: s.peers, ElectionTick: s.cfg.ElectionTick, HeartbeatTick: s.cfg.HeartbeatTick,
		Rand: rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())), MaxEntriesPerMsg: s.batch(),
	}
	sn.tickEvery = 1
	if s.cfg.ClockSkew {
		sn.tickEvery = 1 + s.rng.IntN(3)
	}
	sn.applied, sn.state = 0, 0
	sn.wasLeader = false
	sn.st.OnTruncate = func(from uint64) {
		if sn.node != nil && sn.node.Status().State == raft.Leader {
			s.violate("LeaderAppendOnly", fmt.Sprintf("leader %d truncated its log from index %d", sn.id, from))
		}
	}
	sn.node = raft.NewNode(cfg, sn.st)
}

func (s *Sim) violate(kind, detail string) {
	s.viol = append(s.viol, Violation{Seed: s.cfg.Seed, Step: s.Now, Kind: kind, Detail: detail})
}

func (s *Sim) mix(vals ...uint64) {
	var b [8]byte
	for _, v := range vals {
		binary.LittleEndian.PutUint64(b[:], v)
		for _, c := range b {
			s.hash ^= uint64(c)
			s.hash *= 1099511628211
		}
	}
}

func (s *Sim) reachable(a, b raft.NodeID) bool {
	return s.group == nil || s.group[a] == s.group[b]
}

func (s *Sim) enqueue(m raft.Message) {
	d := s.cfg.MinDelay + s.rng.IntN(s.cfg.MaxDelay-s.cfg.MinDelay+1)
	s.seq++
	s.inflight = append(s.inflight, envelope{at: s.Now + d, seq: s.seq, msg: m})
	if s.faults && s.rng.Float64() < s.cfg.DupRate {
		s.stats.Duplicated++
		s.seq++
		s.inflight = append(s.inflight, envelope{at: s.Now + d + 1 + s.rng.IntN(s.cfg.MaxDelay), seq: s.seq, msg: m})
	}
}

func (s *Sim) injectFaults() {
	if !s.faults {
		return
	}
	var up, down []*simNode
	for _, sn := range s.nodes {
		if sn.node != nil {
			up = append(up, sn)
		} else {
			down = append(down, sn)
		}
	}
	if l := s.Leader(); l != 0 && s.rng.Float64() < s.cfg.PCrashLeader {
		s.nodes[l-1].node = nil
		s.stats.Crashes++
		s.mix(8, uint64(l))
		s.trace("crash leader n%d", l)
		up = up[:0]
		for _, sn := range s.nodes {
			if sn.node != nil {
				up = append(up, sn)
			}
		}
	}
	if len(up) > 0 && s.rng.Float64() < s.cfg.PCrash {
		sn := up[s.rng.IntN(len(up))]
		sn.node = nil // memory lost; sn.st (durable) kept
		s.stats.Crashes++
		s.mix(1, uint64(sn.id))
		s.trace("crash n%d", sn.id)
	}
	if len(down) > 0 && s.rng.Float64() < s.cfg.PRestart {
		sn := down[s.rng.IntN(len(down))]
		s.start(sn)
		s.stats.Restarts++
		s.trace("restart n%d (log last %d, hardstate %+v)", sn.id, sn.st.LastIndex(), sn.st.HardState())
		s.mix(2, uint64(sn.id))
		if s.driver != nil {
			s.driver.Restart(s, sn.id)
		}
	}
	if s.rng.Float64() < s.cfg.PPartition {
		s.group = map[raft.NodeID]int{}
		for _, id := range s.peers {
			s.group[id] = s.rng.IntN(2)
		}
		s.stats.Partitions++
		s.trace("partition %v", s.group)
		s.mix(3)
	} else if s.group != nil && s.rng.Float64() < s.cfg.PHeal {
		s.group = nil
		s.mix(4)
		s.trace("heal")
	}
}

func (s *Sim) deliver() {
	var due, rest []envelope
	for _, e := range s.inflight {
		if e.at <= s.Now {
			due = append(due, e)
		} else {
			rest = append(rest, e)
		}
	}
	s.inflight = rest
	sort.Slice(due, func(i, j int) bool {
		if due[i].at != due[j].at {
			return due[i].at < due[j].at
		}
		return due[i].seq < due[j].seq
	})
	for _, e := range due {
		m := e.msg
		dst := s.nodes[m.To-1]
		if dst.node == nil || !s.reachable(m.From, m.To) || (s.faults && s.rng.Float64() < s.cfg.DropRate) {
			s.stats.Dropped++
			continue
		}
		s.stats.Delivered++
		s.mix(5, uint64(m.Type), uint64(m.From), uint64(m.To), m.Term, m.Index, m.PrevIndex, uint64(len(m.Entries)))
		if DebugTrace != nil && m.Type != raft.MsgAppResp && (m.Type != raft.MsgApp || len(m.Entries) > 0) {
			s.trace("deliver %+v", m)
		}
		dst.node.Step(m)
	}
}

func (s *Sim) tick() {
	for _, sn := range s.nodes {
		if sn.node != nil && s.Now%sn.tickEvery == 0 {
			sn.node.Tick()
		}
	}
}

// collect drains Ready from every node, routes messages, applies entries
// and checks properties.
func (s *Sim) collect() {
	for _, sn := range s.nodes {
		if sn.node == nil {
			continue
		}
		rd := sn.node.Ready()
		for _, m := range rd.Messages {
			s.enqueue(m)
		}
		if rd.Snapshot != nil {
			s.restore(sn, *rd.Snapshot)
		}
		for _, e := range rd.Committed {
			s.checkApply(sn, e)
			if s.driver != nil {
				s.driver.Apply(s, sn.id, e)
			}
		}
		if k := s.cfg.SnapshotEvery; k > 0 && sn.applied >= sn.st.Snapshot().Index+uint64(k) {
			var app []byte
			if s.driver != nil {
				app = s.driver.Snapshot(s, sn.id)
			}
			if sn.node.Compact(sn.applied, encodeSnap(sn.state, app)) {
				s.stats.Snapshots++
				s.mix(9, uint64(sn.id), sn.applied)
				s.trace("compact n%d at %d", sn.id, sn.applied)
			}
		}
	}
	s.checkLeaders()
}

func encodeSnap(state uint64, app []byte) []byte {
	b := make([]byte, 8, 8+len(app))
	binary.LittleEndian.PutUint64(b, state)
	return append(b, app...)
}

// restore installs a snapshot returned by Ready and checks it: it must be
// past what the node applied, and its state must equal the state every
// other node had at that index (Snapshot Safety; a wrong index, term or
// payload shows up here or later as StateMachineSafety).
func (s *Sim) restore(sn *simNode, snap raft.Snapshot) {
	s.stats.SnapshotsInstalled++
	if len(snap.Data) < 8 {
		s.violate("SnapshotSafety", fmt.Sprintf("node %d got a snapshot at %d with %d bytes", sn.id, snap.Index, len(snap.Data)))
		return
	}
	state := binary.LittleEndian.Uint64(snap.Data)
	if snap.Index < sn.applied {
		s.violate("SnapshotSafety", fmt.Sprintf("node %d installed snapshot %d after applying %d", sn.id, snap.Index, sn.applied))
	}
	if want, ok := s.stateAt[snap.Index]; !ok {
		s.violate("SnapshotSafety", fmt.Sprintf("node %d installed snapshot %d that no node reached by applying entries", sn.id, snap.Index))
	} else if want != state {
		s.violate("SnapshotSafety", fmt.Sprintf("node %d installed snapshot %d whose state differs from the state applied at that index", sn.id, snap.Index))
	}
	if t, ok := s.committed[snap.Index]; ok && t.term != snap.Term {
		s.violate("SnapshotSafety", fmt.Sprintf("node %d snapshot %d has term %d, committed entry has term %d", sn.id, snap.Index, snap.Term, t.term))
	}
	sn.applied, sn.state = snap.Index, state
	if s.driver != nil {
		s.driver.Restore(s, sn.id, snap.Data[8:])
	}
	s.mix(10, uint64(sn.id), snap.Index, state)
	s.trace("restore n%d snapshot %d term %d", sn.id, snap.Index, snap.Term)
}

// State Machine Safety: no two nodes apply different entries at an index.
func (s *Sim) checkApply(sn *simNode, e raft.Entry) {
	if e.Index != sn.applied+1 {
		s.violate("ApplyOrder", fmt.Sprintf("node %d applied index %d after %d", sn.id, e.Index, sn.applied))
	}
	sn.applied = e.Index
	id := entryID{e.Term, digest(e.Data)}
	if prev, ok := s.committed[e.Index]; ok && prev != id {
		s.violate("StateMachineSafety", fmt.Sprintf("node %d applied (term %d) at index %d, another node applied (term %d)", sn.id, e.Term, e.Index, prev.term))
	}
	s.committed[e.Index] = id
	sn.state = sn.state*1099511628211 ^ (e.Term<<1 | 1) ^ id.digest
	if want, ok := s.stateAt[e.Index]; !ok {
		s.stateAt[e.Index] = sn.state
	} else if want != sn.state {
		s.violate("StateMachineSafety", fmt.Sprintf("node %d state after index %d differs from another node's", sn.id, e.Index))
	}
	if t := sn.node.Status().Term; s.commitTerm[e.Index] == 0 || t < s.commitTerm[e.Index] {
		s.commitTerm[e.Index] = t
	}
	if e.Index > s.maxCommit {
		s.maxCommit = e.Index
	}
	s.mix(6, uint64(sn.id), e.Index, e.Term, id.digest)
	s.trace("apply n%d idx %d term %d", sn.id, e.Index, e.Term)
}

// Election Safety and Leader Completeness, checked when a node is leader.
func (s *Sim) checkLeaders() {
	for _, sn := range s.nodes {
		if sn.node == nil {
			continue
		}
		st := sn.node.Status()
		if st.Term > s.stats.MaxTerm {
			s.stats.MaxTerm = st.Term
		}
		isLeader := st.State == raft.Leader
		if isLeader {
			if other, ok := s.leaderOf[st.Term]; ok && other != sn.id {
				s.violate("ElectionSafety", fmt.Sprintf("nodes %d and %d both leader in term %d", other, sn.id, st.Term))
			} else if !ok {
				s.leaderOf[st.Term] = sn.id
				s.stats.Elections++
			}
			if !sn.wasLeader {
				s.trace("leader n%d term %d log%s", sn.id, st.Term, s.logTerms(sn))
				s.checkCompleteness(sn, st.Term)
			}
		}
		sn.wasLeader = isLeader
	}
}

// Leader Completeness (Raft paper, Figure 3): an entry committed in term t
// is in the log of every leader of a term > t. A leader of an older term
// can be elected after a newer term committed entries (a delayed vote
// reply) and need not have them; it cannot commit anything either, since a
// majority has moved on. Found as a false positive at ownsim seed 9736.
func (s *Sim) checkCompleteness(sn *simNode, term uint64) {
	last := sn.st.LastIndex()
	snap := sn.st.Snapshot()
	if snap.Index > 0 {
		// The compacted prefix: the snapshot's state was checked against
		// the applied state when it was made or installed; here check only
		// that it ends on the committed entry.
		if t, ok := s.committed[snap.Index]; ok && t.term != snap.Term {
			s.violate("LeaderCompleteness", fmt.Sprintf("leader %d (term %d) has snapshot %d at term %d, committed term %d", sn.id, term, snap.Index, snap.Term, t.term))
			return
		}
	}
	// Committed indexes are contiguous (ApplyOrder), so iterate in order:
	// map iteration would make the reported violation nondeterministic.
	for idx := snap.Index + 1; idx <= s.maxCommit; idx++ {
		if s.commitTerm[idx] >= term {
			continue // committed in this term or later: not required
		}
		id := s.committed[idx]
		if idx > last {
			s.violate("LeaderCompleteness", fmt.Sprintf("leader %d (term %d) lacks committed index %d (its last index %d)", sn.id, term, idx, last))
			return
		}
		if sn.st.Term(idx) != id.term || digest(sn.st.Entries(idx, idx+1)[0].Data) != id.digest {
			s.violate("LeaderCompleteness", fmt.Sprintf("leader %d (term %d) has a different entry at committed index %d", sn.id, term, idx))
			return
		}
	}
}

// Log Matching: if two logs have an entry with the same index and term,
// they are identical up to that index. Checked across all storages
// (including crashed nodes'), from the highest common point down.
func (s *Sim) checkLogMatching() {
	for i := 0; i < len(s.nodes); i++ {
		for j := i + 1; j < len(s.nodes); j++ {
			a, b := s.nodes[i].st, s.nodes[j].st
			n := min(a.LastIndex(), b.LastIndex())
			lo := max(a.FirstIndex(), b.FirstIndex()) // compacted prefixes are compared via snapshots
			matched := false
			for k := n; k >= lo; k-- {
				ta, tb := a.Term(k), b.Term(k)
				if !matched && ta == tb {
					matched = true
				}
				if matched {
					ea, eb := a.Entries(k, k+1)[0], b.Entries(k, k+1)[0]
					if ea.Term != eb.Term || !bytes.Equal(ea.Data, eb.Data) || (ea.Data == nil) != (eb.Data == nil) {
						s.violate("LogMatching", fmt.Sprintf("nodes %d,%d agree at a later index but differ at %d", s.nodes[i].id, s.nodes[j].id, k))
						return
					}
				}
			}
		}
	}
}

const maxInflight = 200_000

func (s *Sim) step() {
	s.injectFaults()
	s.deliver()
	if len(s.inflight) > maxInflight {
		// A message storm (e.g. a reply loop amplified by duplication) would
		// otherwise run the harness out of memory; report it as a bug.
		s.violate("MessageStorm", fmt.Sprintf("%d messages in flight", len(s.inflight)))
		s.inflight = nil
	}
	s.tick()
	if s.driver != nil {
		s.driver.Step(s)
	} else if s.rng.Float64() < s.cfg.ProposeRate {
		if l := s.Leader(); l != 0 {
			s.seq++
			s.Node(l).Propose([]byte(fmt.Sprintf("p%d", s.seq)))
		}
	}
	s.collect()
	if s.Now%50 == 0 {
		s.checkLogMatching()
	}
	s.Now++
}

// Run executes the fault phase, then heals and checks liveness.
func (s *Sim) Run() (res Result) {
	defer func() {
		// A panic inside Raft (e.g. an impossible log access) is a found bug,
		// not a crash of the harness.
		if r := recover(); r != nil {
			s.violate("Panic", fmt.Sprint(r))
			res = Result{Violations: s.viol, Stats: s.stats, TraceHash: s.hash}
		}
	}()
	for s.Now < s.cfg.Steps && len(s.viol) == 0 {
		s.step()
	}
	// Liveness phase: no new faults, heal, restart everyone.
	s.faults, s.group = false, nil
	for _, sn := range s.nodes {
		if sn.node == nil {
			s.start(sn)
			if s.driver != nil {
				s.driver.Restart(s, sn.id)
			}
		}
	}
	s.stats.HealStepsToConverge = -1
	var marker uint64
	start := s.Now
	for s.Now < start+s.cfg.HealSteps && len(s.viol) == 0 {
		s.step()
		if s.driver != nil {
			if s.driver.Done(s) && s.allApplied(s.maxCommit) {
				s.stats.HealStepsToConverge = s.Now - start
				break
			}
			continue
		}
		if marker == 0 {
			if l := s.Leader(); l != 0 {
				if idx, _, ok := s.Node(l).Propose([]byte("liveness")); ok {
					marker = idx
				}
			}
		} else if s.allApplied(marker) {
			s.stats.HealStepsToConverge = s.Now - start
			break
		}
	}
	s.checkLogMatching()
	if s.stats.HealStepsToConverge < 0 && len(s.viol) == 0 {
		s.violate("Liveness", fmt.Sprintf("no convergence within %d steps after healing (max term %d, leader %d)", s.cfg.HealSteps, s.stats.MaxTerm, s.Leader()))
	}
	s.stats.Committed = int(s.maxCommit)
	s.mix(7, s.maxCommit)
	return Result{Violations: s.viol, Stats: s.stats, TraceHash: s.hash}
}

// allApplied reports whether every node has applied at least idx.
func (s *Sim) allApplied(idx uint64) bool {
	if idx == 0 {
		return false
	}
	for _, sn := range s.nodes {
		if sn.node == nil || sn.applied < idx {
			return false
		}
	}
	return true
}

func (s *Sim) batch() int {
	if s.cfg.MaxEntriesPerMsg > 0 {
		return s.cfg.MaxEntriesPerMsg
	}
	return 64
}

// SwarmConfig draws a per-seed fault profile ("swarm testing"): every seed
// gets its own cluster size, loss/dup/delay, crash, leader-crash and
// partition rates, clock skew, batch size and load. A single fixed profile
// explores a narrow band of schedules; varying it is what finds bugs that
// need unusual combinations (measured: EVIDENCE E13).
func SwarmConfig(seed uint64) Config {
	r := rand.New(rand.NewPCG(seed, 0x5a4a))
	f := func(lo, hi float64) float64 { return lo + r.Float64()*(hi-lo) }
	c := DefaultConfig(seed)
	c.Nodes = []int{3, 5, 5}[r.IntN(3)]
	c.Steps = 1000 + r.IntN(2001)
	c.MaxDelay = 1 + r.IntN(10)
	c.DropRate = f(0, 0.3)
	c.DupRate = f(0, 0.1)
	c.PCrash = f(0, 0.03)
	c.PCrashLeader = f(0, 0.03)
	c.PRestart = f(0.01, 0.1)
	c.PPartition = f(0, 0.02)
	c.PHeal = f(0.005, 0.05)
	c.ClockSkew = r.IntN(2) == 0
	c.ProposeRate = f(0.05, 0.9)
	c.MaxEntriesPerMsg = []int{1, 2, 4, 16, 64}[r.IntN(5)]
	c.HealSteps = 3000
	// Drawn last so the fields above keep their values for old seeds.
	c.SnapshotEvery = []int{0, 2, 5, 20, 100}[r.IntN(5)]
	return c
}

// DebugTrace, when set (debugging only), receives a line per notable event:
// faults, deliveries of non-heartbeat messages, applies, new leaders.
// Tracing does not consume randomness, so a traced run is the same run.
var DebugTrace func(string)

func (s *Sim) trace(format string, args ...any) {
	if DebugTrace != nil {
		DebugTrace(fmt.Sprintf("t=%d ", s.Now) + fmt.Sprintf(format, args...))
	}
}

// logTerms renders a node's log as " index:term" pairs.
func (s *Sim) logTerms(sn *simNode) string {
	out := ""
	if f := sn.st.FirstIndex(); f > 1 {
		out = fmt.Sprintf(" snap@%d:%d", f-1, sn.st.Term(f-1))
	}
	for i := sn.st.FirstIndex(); i <= sn.st.LastIndex(); i++ {
		out += fmt.Sprintf(" %d:%d", i, sn.st.Term(i))
	}
	return out
}
