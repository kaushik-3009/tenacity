package meta

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/kaushik-3009/tenacity/internal/kv"
	"github.com/kaushik-3009/tenacity/internal/raft"

	_ "modernc.org/sqlite" // pure-Go SQLite driver
)

// Config of a metadata node.
type Config struct {
	ID    raft.NodeID
	Peers map[raft.NodeID]string // every voter (including ID) -> base URL, e.g. http://127.0.0.1:7201
	Dir   string                 // the Raft log lives at Dir/meta-<ID>.db

	Tick          time.Duration // default 50ms
	ElectionTick  int           // default 20 ticks (1-2 s election timeout)
	HeartbeatTick int           // default 2 ticks
	// SnapshotEvery: compact the log once this many entries have been
	// applied since the last snapshot (ADR-0016). Default 1000; <0 never.
	SnapshotEvery int
	Logger        *slog.Logger
}

// Node is one metadata replica plus a KV client session for its process.
type Node struct {
	cfg    Config
	st     *Storage
	rn     *raft.Node // owned by the run goroutine
	sm     *kv.StateMachine
	inbox  chan []raft.Message
	props  chan proposal
	status chan chan raft.Status

	waiters map[waitKey]chan kv.Result // run goroutine only
	applied uint64                     // run goroutine only

	senders map[raft.NodeID]chan raft.Message
	hc      *http.Client
	log     *slog.Logger

	doMu     sync.Mutex // one outstanding request per client session (ADR-0012)
	clientID uint64
	seq      uint64
	hint     raft.NodeID

	stop chan struct{}
	done chan struct{}
}

type waitKey struct{ client, seq uint64 }

type proposal struct {
	op    kv.Op
	reply chan proposeReply
}

type proposeReply struct {
	wait chan kv.Result // nil: not leader
	lead raft.NodeID
}

func randUint64() uint64 {
	var b [8]byte
	if _, err := crand.Read(b[:]); err != nil {
		panic(err)
	}
	return binary.LittleEndian.Uint64(b[:])
}

func newRand(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 0x6d657461)) }

// Start opens the log, rebuilds the state machine by replaying it and
// starts the Raft loop and senders. Serve Handler() on the node's address.
func Start(cfg Config) (*Node, error) {
	if cfg.Tick == 0 {
		cfg.Tick = 50 * time.Millisecond
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = 20
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = 2
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 1000
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("meta: node %d is not in its peer list", cfg.ID)
	}
	st, err := OpenStorage(filepath.Join(cfg.Dir, fmt.Sprintf("meta-%d.db", cfg.ID)))
	if err != nil {
		return nil, err
	}
	var peers []raft.NodeID
	for id := range cfg.Peers {
		peers = append(peers, id)
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i] < peers[j] })
	n := &Node{
		cfg: cfg, st: st, sm: kv.New(kv.Options{}),
		rn: raft.NewNode(raft.Config{ID: cfg.ID, Peers: peers, ElectionTick: cfg.ElectionTick,
			HeartbeatTick: cfg.HeartbeatTick, Rand: newRand(randUint64()), MaxEntriesPerMsg: 64}, st),
		inbox: make(chan []raft.Message, 256), props: make(chan proposal), status: make(chan chan raft.Status),
		waiters: map[waitKey]chan kv.Result{}, senders: map[raft.NodeID]chan raft.Message{},
		hc: &http.Client{Timeout: 2 * time.Second}, log: cfg.Logger.With("component", "meta", "node", cfg.ID),
		clientID: randUint64() | 1, stop: make(chan struct{}), done: make(chan struct{}),
	}
	for _, id := range peers {
		if id != cfg.ID {
			ch := make(chan raft.Message, 1024)
			n.senders[id] = ch
			go n.sender(id, ch)
		}
	}
	go n.run()
	return n, nil
}

// Close stops the node (the log stays on disk).
func (n *Node) Close() error {
	close(n.stop)
	<-n.done
	return n.st.Close()
}

func (n *Node) run() {
	defer close(n.done)
	t := time.NewTicker(n.cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
			n.rn.Tick()
		case ms := <-n.inbox:
			for _, m := range ms {
				if m.To == n.cfg.ID {
					n.rn.Step(m)
				}
			}
		case p := <-n.props:
			if _, _, ok := n.rn.Propose(kv.Encode(p.op)); ok {
				ch := make(chan kv.Result, 1)
				n.waiters[waitKey{p.op.ClientID, p.op.Seq}] = ch
				p.reply <- proposeReply{wait: ch}
			} else {
				p.reply <- proposeReply{lead: n.rn.Status().Lead}
			}
		case ch := <-n.status:
			ch <- n.rn.Status()
		}
		rd := n.rn.Ready()
		for _, m := range rd.Messages {
			select {
			case n.senders[m.To] <- m:
			default: // queue full: drop (Raft tolerates loss)
			}
		}
		if rd.Snapshot != nil {
			if err := n.sm.Restore(rd.Snapshot.Data); err != nil {
				panic(fmt.Sprintf("meta: snapshot at %d: %v", rd.Snapshot.Index, err))
			}
			n.applied = rd.Snapshot.Index
			n.log.Info("restored snapshot", "index", rd.Snapshot.Index, "bytes", len(rd.Snapshot.Data))
		}
		for _, e := range rd.Committed {
			n.applied = e.Index
			if e.Data == nil {
				continue
			}
			op, err := kv.Decode(e.Data)
			if err != nil {
				panic(fmt.Sprintf("meta: undecodable entry %d: %v", e.Index, err))
			}
			r := n.sm.Apply(op)
			k := waitKey{op.ClientID, op.Seq}
			if ch, ok := n.waiters[k]; ok {
				ch <- r
				delete(n.waiters, k)
			}
		}
		if n.cfg.SnapshotEvery > 0 && n.applied >= n.st.Snapshot().Index+uint64(n.cfg.SnapshotEvery) {
			n.rn.Compact(n.applied, n.sm.Snapshot())
		}
	}
}

// sender batches messages to one peer over HTTP.
func (n *Node) sender(to raft.NodeID, ch chan raft.Message) {
	url := n.cfg.Peers[to] + "/raft/msg"
	for {
		var batch []raft.Message
		select {
		case <-n.stop:
			return
		case m := <-ch:
			batch = append(batch, m)
		}
	drain:
		for len(batch) < 64 {
			select {
			case m := <-ch:
				batch = append(batch, m)
			default:
				break drain
			}
		}
		b, _ := json.Marshal(batch)
		resp, err := n.hc.Post(url, "application/json", bytes.NewReader(b))
		if err == nil {
			resp.Body.Close()
		}
		// Errors are message loss; Raft retries through heartbeats/timeouts.
	}
}

// Status returns the Raft node's view.
func (n *Node) Status() raft.Status {
	ch := make(chan raft.Status, 1)
	select {
	case n.status <- ch:
		return <-ch
	case <-n.done:
		return raft.Status{}
	}
}

// proposeAndWait proposes op locally and waits for it to be applied here.
// errNotLeader carries the leader hint.
func (n *Node) proposeAndWait(ctx context.Context, op kv.Op) (kv.Result, error) {
	p := proposal{op: op, reply: make(chan proposeReply, 1)}
	select {
	case n.props <- p:
	case <-ctx.Done():
		return kv.Result{}, ctx.Err()
	case <-n.done:
		return kv.Result{}, errors.New("meta: node closed")
	}
	r := <-p.reply
	if r.wait == nil {
		return kv.Result{}, &notLeader{lead: r.lead}
	}
	select {
	case res := <-r.wait:
		return res, nil
	case <-ctx.Done():
		return kv.Result{}, ctx.Err()
	}
}

type notLeader struct{ lead raft.NodeID }

func (e *notLeader) Error() string { return fmt.Sprintf("meta: not leader (leader hint %d)", e.lead) }

// Do executes op linearizably (through the Raft log) with this process's
// client session, retrying at the leader until it is applied or ctx ends.
// A retried request that commits twice executes once (kv sessions).
func (n *Node) Do(ctx context.Context, op kv.Op) (kv.Result, error) {
	n.doMu.Lock()
	defer n.doMu.Unlock()
	n.seq++
	op.ClientID, op.Seq = n.clientID, n.seq
	var ids []raft.NodeID
	for id := range n.cfg.Peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	rr := 0
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return kv.Result{}, err
		}
		target := n.hint
		if target == 0 {
			if st := n.Status(); st.Lead != 0 {
				target = st.Lead
			} else {
				target = ids[rr%len(ids)]
				rr++
			}
		}
		actx, cancel := context.WithTimeout(ctx, 2*time.Second)
		var res kv.Result
		var err error
		if target == n.cfg.ID {
			res, err = n.proposeAndWait(actx, op)
		} else {
			res, err = n.forward(actx, target, op)
		}
		cancel()
		if err == nil {
			n.hint = target
			return res, nil
		}
		var nl *notLeader
		if errors.As(err, &nl) && nl.lead != 0 && nl.lead != target {
			n.hint = nl.lead
			continue
		}
		n.hint = 0
		select {
		case <-time.After(time.Duration(min(attempt+1, 10)) * 50 * time.Millisecond):
		case <-ctx.Done():
			return kv.Result{}, ctx.Err()
		}
	}
}

func (n *Node) forward(ctx context.Context, to raft.NodeID, op kv.Op) (kv.Result, error) {
	b, _ := json.Marshal(op)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.cfg.Peers[to]+"/meta/op", bytes.NewReader(b))
	if err != nil {
		return kv.Result{}, err
	}
	resp, err := n.hc.Do(req)
	if err != nil {
		return kv.Result{}, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		var r kv.Result
		err := json.NewDecoder(resp.Body).Decode(&r)
		return r, err
	case http.StatusMisdirectedRequest:
		var h struct{ Leader raft.NodeID }
		_ = json.NewDecoder(resp.Body).Decode(&h)
		return kv.Result{}, &notLeader{lead: h.Leader}
	}
	return kv.Result{}, fmt.Errorf("meta: forward to %d: http %d", to, resp.StatusCode)
}

// Handler serves the inter-node endpoints: /raft/msg and /meta/op.
func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft/msg", func(w http.ResponseWriter, r *http.Request) {
		var ms []raft.Message
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<20)).Decode(&ms); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		select {
		case n.inbox <- ms:
		case <-r.Context().Done():
		case <-n.done:
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /meta/op", func(w http.ResponseWriter, r *http.Request) {
		var op kv.Op
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&op); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		res, err := n.proposeAndWait(r.Context(), op)
		var nl *notLeader
		switch {
		case errors.As(err, &nl):
			w.WriteHeader(http.StatusMisdirectedRequest)
			_ = json.NewEncoder(w).Encode(struct{ Leader raft.NodeID }{nl.lead})
		case err != nil:
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		default:
			_ = json.NewEncoder(w).Encode(res)
		}
	})
	return mux
}
