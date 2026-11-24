// Package ownsim simulates the shard-ownership protocol (package ownership)
// end to end on the deterministic Raft simulator: server "members" are KV
// clients that poll shard records, claim unowned shards, and take over owned
// ones at random (an adversarial failure detector that suspects live nodes
// arbitrarily). Owners acquire the shard's storage and write to it; members
// pause (GC stall, slow disk) with a write still in flight that lands after
// the pause, the classic case fencing exists for.
//
// Checked after every storage operation:
//   - EpochClaimedTwice: two members each won the same epoch of a shard.
//   - StaleWriteAccepted: shard storage accepted a write at a lower epoch
//     after one at a higher epoch (two writers interleaved).
//   - WriteByNonOwner: an accepted write at epoch e did not come from the
//     member that won epoch e.
//
// plus everything kvsim checks (Raft safety, linearizability of all KV
// operations, liveness). Liveness here: after healing, every shard has an
// owner that has acquired its storage and committed a write.
package ownsim

import (
	"fmt"
	"math/rand/v2"
	"sort"

	"github.com/kaushik-3009/tenacity/internal/kv"
	"github.com/kaushik-3009/tenacity/internal/kvsim"
	"github.com/kaushik-3009/tenacity/internal/ownership"
	"github.com/kaushik-3009/tenacity/internal/raftsim"
)

// Config of the ownership workload.
type Config struct {
	Members   int
	Shards    int
	PollRate  float64 // per-step probability an idle member reads its next shard record
	PSteal    float64 // per read of another member's record: take the shard over (fault phase only)
	PWrite    float64 // per step per held shard: write to the shard
	PPause    float64 // per step per member: pause (fault phase only)
	MaxPause  int     // pause length 1..MaxPause steps
	ExtraLate int     // a write issued before a pause lands up to this much after it ends

	// Negative controls:
	NoFencing   bool // shard storage accepts every write (no epoch check)
	BlindClaims bool // claim with Put instead of CAS
}

// SwarmConfig draws a per-seed fault profile for Raft and the KV clients
// (kvsim.SwarmConfig) and a per-seed ownership workload.
func SwarmConfig(seed uint64) (kvsim.Config, Config) {
	kc := kvsim.SwarmConfig(seed)
	r := rand.New(rand.NewPCG(seed, 0x0b5e))
	oc := Config{
		Members:   2 + r.IntN(4),
		Shards:    1 + r.IntN(6),
		PollRate:  0.05 + r.Float64()*0.4,
		PSteal:    r.Float64() * 0.3,
		PWrite:    0.02 + r.Float64()*0.3,
		PPause:    r.Float64() * 0.01,
		MaxPause:  10 + r.IntN(300),
		ExtraLate: r.IntN(20),
	}
	kc.Clients = oc.Members
	return kc, oc
}

// Run one simulation with the ownership workload.
func Run(kc kvsim.Config, oc Config) kvsim.Result {
	kc.Clients = oc.Members
	kc.Workload = func(kvsim.Config) kvsim.Workload { return newWorkload(kc.Sim.Seed, oc) }
	return kvsim.Run(kc)
}

type msgKind uint8

const (
	acquireReq msgKind = iota + 1
	acquireAck
	write
)

type msg struct {
	at, seq int
	kind    msgKind
	shard   int
	member  int
	epoch   uint64
	ok      bool
}

type member struct {
	id          int
	name        string
	pausedUntil int
	cursor      int
	queued      *kv.Op         // a claim to send after the read that triggered it
	held        map[int]uint64 // shard -> epoch acquired in storage (serving)
	acquiring   map[int]uint64 // shard -> epoch of an acquire in flight
}

type accepted struct {
	epoch  uint64
	member int
	step   int
}

type workload struct {
	seed      uint64
	cfg       Config
	members   []*member
	fences    []ownership.Fence
	writes    [][]accepted
	claims    []map[uint64]int // shard -> epoch -> member that won it
	net       []msg
	nseq      int
	healStart int
	converged bool
	viol      []raftsim.Violation
	stats     map[string]int
}

func newWorkload(seed uint64, cfg Config) *workload {
	w := &workload{seed: seed, cfg: cfg, fences: make([]ownership.Fence, cfg.Shards),
		writes: make([][]accepted, cfg.Shards), claims: make([]map[uint64]int, cfg.Shards), healStart: -1,
		stats: map[string]int{}}
	for i := range w.claims {
		w.claims[i] = map[uint64]int{}
	}
	for i := 1; i <= cfg.Members; i++ {
		w.members = append(w.members, &member{id: i, name: fmt.Sprintf("m%d", i), held: map[int]uint64{}, acquiring: map[int]uint64{}})
	}
	return w
}

func (w *workload) violate(s *raftsim.Sim, kind, detail string) {
	w.viol = append(w.viol, raftsim.Violation{Seed: w.seed, Step: s.Now, Kind: kind, Detail: detail})
}

// send queues a storage message (shared storage: delayed, never lost).
func (w *workload) send(s *raftsim.Sim, m msg, extra int) {
	c := s.Config()
	w.nseq++
	m.at, m.seq = s.Now+c.MinDelay+s.Rand().IntN(c.MaxDelay-c.MinDelay+1)+extra, w.nseq
	w.net = append(w.net, m)
}

func (w *workload) Next(s *raftsim.Sim, c int) (kv.Op, bool) {
	m := w.members[c-1]
	if s.Now < m.pausedUntil || w.converged {
		return kv.Op{}, false
	}
	if m.queued != nil {
		op := *m.queued
		m.queued = nil
		return op, true
	}
	if s.Rand().Float64() >= w.cfg.PollRate {
		return kv.Op{}, false
	}
	op := kv.Op{Type: kv.Get, Key: ownership.Key(m.cursor)}
	m.cursor = (m.cursor + 1) % w.cfg.Shards
	return op, true
}

func (w *workload) Completed(s *raftsim.Sim, c int, op kv.Op, res kv.Result) {
	m := w.members[c-1]
	sh, ok := ownership.ShardOfKey(op.Key)
	if !ok {
		return
	}
	switch op.Type {
	case kv.Get:
		rec, err := ownership.Parse(res.Value)
		if err != nil {
			w.violate(s, "BadRecord", err.Error())
			return
		}
		if rec.Owner == m.name {
			w.ensureAcquire(s, m, sh, rec.Epoch)
		} else {
			// Learned that someone else owns it: stop serving.
			delete(m.held, sh)
			delete(m.acquiring, sh)
		}
		steal := rec.Owner != "" && rec.Owner != m.name && s.FaultsActive() && s.Rand().Float64() < w.cfg.PSteal
		if rec.Owner == "" || steal {
			claim := ownership.ClaimOp(sh, res.Value, rec, m.name)
			if w.cfg.BlindClaims {
				claim = kv.Op{Type: kv.Put, Key: claim.Key, Value: claim.Value}
			}
			m.queued = &claim
			if steal {
				w.stats["steals_attempted"]++
			}
		}
	case kv.CAS, kv.Put:
		if op.Type == kv.CAS && !res.OK {
			w.stats["claims_lost"]++
			return
		}
		rec, _ := ownership.Parse(op.Value)
		w.stats["claims_won"]++
		if prev, ok := w.claims[sh][rec.Epoch]; ok && prev != m.id {
			w.violate(s, "EpochClaimedTwice", fmt.Sprintf("shard %d epoch %d won by m%d and m%d", sh, rec.Epoch, prev, m.id))
		}
		w.claims[sh][rec.Epoch] = m.id
		w.ensureAcquire(s, m, sh, rec.Epoch)
	}
}

func (w *workload) ensureAcquire(s *raftsim.Sim, m *member, sh int, epoch uint64) {
	if m.held[sh] == epoch || m.acquiring[sh] == epoch {
		return
	}
	delete(m.held, sh) // an older epoch of ours is no longer valid
	m.acquiring[sh] = epoch
	w.send(s, msg{kind: acquireReq, shard: sh, member: m.id, epoch: epoch}, 0)
}

func (w *workload) Step(s *raftsim.Sim) {
	if !s.FaultsActive() && w.healStart < 0 {
		w.healStart = s.Now
	}
	var due, rest []msg
	for _, m := range w.net {
		if m.at <= s.Now {
			due = append(due, m)
		} else {
			rest = append(rest, m)
		}
	}
	w.net = rest
	sort.Slice(due, func(i, j int) bool {
		if due[i].at != due[j].at {
			return due[i].at < due[j].at
		}
		return due[i].seq < due[j].seq
	})
	for _, m := range due {
		w.deliver(s, m)
	}
	for _, m := range w.members {
		if s.Now < m.pausedUntil {
			continue
		}
		if s.FaultsActive() && s.Rand().Float64() < w.cfg.PPause {
			// A write issued just before the stall lands after it.
			d := 1 + s.Rand().IntN(w.cfg.MaxPause)
			m.pausedUntil = s.Now + d
			w.stats["pauses"]++
			for _, sh := range sortedKeys(m.held) {
				w.send(s, msg{kind: write, shard: sh, member: m.id, epoch: m.held[sh]}, d+s.Rand().IntN(w.cfg.ExtraLate+1))
				w.stats["late_writes_sent"]++
			}
			continue
		}
		for _, sh := range sortedKeys(m.held) {
			if s.Rand().Float64() < w.cfg.PWrite {
				w.send(s, msg{kind: write, shard: sh, member: m.id, epoch: m.held[sh]}, 0)
			}
		}
	}
	w.converged = w.healStart >= 0 && w.isConverged()
}

func (w *workload) deliver(s *raftsim.Sim, m msg) {
	f := &w.fences[m.shard]
	mem := w.members[m.member-1]
	switch m.kind {
	case acquireReq:
		ok := f.Acquire(mem.name, m.epoch)
		if !ok {
			w.stats["acquires_rejected"]++
		}
		w.send(s, msg{kind: acquireAck, shard: m.shard, member: m.member, epoch: m.epoch, ok: ok}, 0)
	case acquireAck:
		if mem.acquiring[m.shard] == m.epoch {
			delete(mem.acquiring, m.shard)
			if m.ok {
				mem.held[m.shard] = m.epoch
			}
		}
	case write:
		if !w.cfg.NoFencing && !f.Write(m.epoch) {
			w.stats["writes_fenced"]++
			return
		}
		ws := w.writes[m.shard]
		if n := len(ws); n > 0 && ws[n-1].epoch > m.epoch {
			w.violate(s, "StaleWriteAccepted", fmt.Sprintf("shard %d accepted m%d's write at epoch %d after m%d's at epoch %d",
				m.shard, m.member, m.epoch, ws[n-1].member, ws[n-1].epoch))
		}
		if owner, ok := w.claims[m.shard][m.epoch]; !ok || owner != m.member {
			w.violate(s, "WriteByNonOwner", fmt.Sprintf("shard %d accepted m%d's write at epoch %d, won by m%d", m.shard, m.member, m.epoch, owner))
		}
		w.writes[m.shard] = append(ws, accepted{epoch: m.epoch, member: m.member, step: s.Now})
		w.stats["writes_accepted"]++
	}
}

// isConverged: every shard's storage has a current owner (per its fence)
// that still holds it and has committed a write at that epoch since healing.
func (w *workload) isConverged() bool {
	for sh := range w.fences {
		f := w.fences[sh]
		if f.Epoch == 0 {
			return false
		}
		ws := w.writes[sh]
		if len(ws) == 0 || ws[len(ws)-1].epoch != f.Epoch || ws[len(ws)-1].step < w.healStart {
			return false
		}
		for _, m := range w.members {
			if len(m.acquiring) > 0 {
				return false
			}
		}
	}
	return true
}

func (w *workload) Done(*raftsim.Sim) bool { return w.converged }

func (w *workload) Check() []raftsim.Violation { return w.viol }

// Stats implements kvsim's optional stats interface.
func (w *workload) Stats() map[string]int { return w.stats }

func sortedKeys(m map[int]uint64) []int {
	ks := make([]int, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Ints(ks)
	return ks
}
