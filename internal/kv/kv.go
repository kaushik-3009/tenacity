// Package kv is the replicated key-value state machine that holds cluster
// metadata (shard ownership, epochs). It runs on top of Raft: every
// operation, reads included, is a log entry, and every replica applies the
// same entries in the same order, so replicas never diverge.
//
// Client sessions give exactly-once semantics under retries (Raft thesis,
// section 6.3): each client numbers its requests 1, 2, 3, ... and has at most
// one outstanding. The state machine remembers, per client, the highest
// sequence number applied and its result; a retried request (same seq) that
// commits again returns the cached result instead of executing twice.
package kv

import (
	"encoding/json"
	"fmt"
)

// OpType of an operation.
type OpType uint8

const (
	Get OpType = iota + 1
	Put
	Append // non-idempotent on purpose: a duplicate execution is visible
	CAS    // compare-and-swap: Value replaces the current value iff it equals Expect
)

func (t OpType) String() string {
	return [...]string{"?", "get", "put", "append", "cas"}[min(int(t), 4)]
}

// Op is a client request.
type Op struct {
	ClientID uint64 `json:"c"`
	Seq      uint64 `json:"s"`
	Type     OpType `json:"t"`
	Key      string `json:"k"`
	Value    string `json:"v,omitempty"`
	Expect   string `json:"e,omitempty"`
	// Also lists extra keys read in the same step, after the op itself
	// executes; their values come back in Result.Values in this order.
	// One log entry then does the work of several, which is what keeps the
	// ownership controller's round to one Raft write (EVIDENCE E19). The
	// kvsim linearizability model does not use it: its workloads never set
	// Also, and the model checks Key only.
	Also []string `json:"a,omitempty"`
}

// Result of applying an Op.
type Result struct {
	Value  string   `json:"v"` // value after a read; previous value for CAS
	Values []string `json:"vs,omitempty"`
	OK     bool     `json:"ok"`
	// Stale: seq is below the client's latest; the reply is meaningless
	// (the client has already moved on) and nothing was executed.
	Stale bool `json:"stale,omitempty"`
}

// Encode an Op as log entry data (never nil: nil is Raft's no-op marker).
func Encode(op Op) []byte {
	b, err := json.Marshal(op)
	if err != nil {
		panic(err)
	}
	return b
}

// Decode log entry data.
func Decode(b []byte) (Op, error) {
	var op Op
	err := json.Unmarshal(b, &op)
	return op, err
}

type session struct {
	seq    uint64
	result Result
}

// Options for a state machine.
type Options struct {
	// DisableDedup turns off session deduplication. Only for negative
	// controls: it shows that the linearizability check detects duplicates.
	DisableDedup bool
}

// StateMachine is one replica's copy of the data. Not safe for concurrent use.
type StateMachine struct {
	opt      Options
	data     map[string]string
	sessions map[uint64]session
	// Executed counts operations executed (not deduplicated), for tests.
	Executed int
}

// New returns an empty state machine.
func New(opt Options) *StateMachine {
	return &StateMachine{opt: opt, data: map[string]string{}, sessions: map[uint64]session{}}
}

// Apply executes a committed operation, at most once per (client, seq).
func (sm *StateMachine) Apply(op Op) Result {
	if s, ok := sm.sessions[op.ClientID]; ok && !sm.opt.DisableDedup {
		switch {
		case op.Seq == s.seq:
			return s.result // retry of the latest request: same answer, no re-execution
		case op.Seq < s.seq:
			return Result{Stale: true}
		}
	}
	r := sm.execute(op)
	if len(op.Also) > 0 {
		r.Values = make([]string, len(op.Also))
		for i, k := range op.Also {
			r.Values[i] = sm.data[k]
		}
	}
	sm.Executed++
	sm.sessions[op.ClientID] = session{seq: op.Seq, result: r}
	return r
}

func (sm *StateMachine) execute(op Op) Result {
	cur := sm.data[op.Key]
	switch op.Type {
	case Get:
		return Result{Value: cur, OK: true}
	case Put:
		sm.data[op.Key] = op.Value
		return Result{OK: true}
	case Append:
		sm.data[op.Key] = cur + op.Value
		return Result{OK: true}
	case CAS:
		if cur != op.Expect {
			return Result{Value: cur, OK: false}
		}
		sm.data[op.Key] = op.Value
		return Result{Value: cur, OK: true}
	}
	panic(fmt.Sprintf("kv: unknown op type %d", op.Type))
}

type snapshotJSON struct {
	Data     map[string]string    `json:"d"`
	Sessions map[uint64]sessionJS `json:"s"`
	Executed int                  `json:"x"`
}

type sessionJS struct {
	Seq    uint64 `json:"q"`
	Result Result `json:"r"`
}

// Snapshot serializes the whole state: data and client sessions (without
// the sessions, a retry that commits after a compaction would execute
// again). Used as Raft snapshot data (ADR-0016).
func (sm *StateMachine) Snapshot() []byte {
	js := snapshotJSON{Data: sm.data, Sessions: make(map[uint64]sessionJS, len(sm.sessions)), Executed: sm.Executed}
	for id, s := range sm.sessions {
		js.Sessions[id] = sessionJS{Seq: s.seq, Result: s.result}
	}
	b, err := json.Marshal(js)
	if err != nil {
		panic(err)
	}
	return b
}

// Restore replaces the state with a Snapshot.
func (sm *StateMachine) Restore(b []byte) error {
	var js snapshotJSON
	if err := json.Unmarshal(b, &js); err != nil {
		return fmt.Errorf("kv: restore: %w", err)
	}
	sm.data = js.Data
	if sm.data == nil {
		sm.data = map[string]string{}
	}
	sm.sessions = make(map[uint64]session, len(js.Sessions))
	for id, s := range js.Sessions {
		sm.sessions[id] = session{seq: s.Seq, result: s.Result}
	}
	sm.Executed = js.Executed
	return nil
}

// Read returns the local value without going through the log. It is NOT
// linearizable on its own (a deposed leader or a lagging replica may be
// stale); used only by the negative control in the simulator.
func (sm *StateMachine) Read(key string) string { return sm.data[key] }
