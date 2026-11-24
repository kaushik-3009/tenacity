package ownership

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/kaushik-3009/tenacity/internal/kv"
)

// Meta is the linearizable KV the controller uses (meta.Node in a server).
type Meta interface {
	Do(ctx context.Context, op kv.Op) (kv.Result, error)
}

// ControllerConfig configures a node's ownership controller.
type ControllerConfig struct {
	Me     string   // this node's name (as stored in records)
	Peers  []string // every node's name, including Me
	Shards int
	// Interval between rounds (heartbeat + read all records). Default 500ms.
	Interval time.Duration
	// DeadAfter: a node whose heartbeat value has not changed for this long
	// (by this node's monotonic clock) is presumed dead and its shards may
	// be taken. Only availability depends on this; safety comes from CAS
	// claims and storage fencing (ADR-0013). Default 3s.
	DeadAfter time.Duration
	// Gain is called when this node owns shard at epoch and should start
	// serving it (acquire storage at epoch first). An error means "not
	// serving"; the next round retries.
	Gain func(shard int, epoch uint64) error
	// Lose is called when this node must stop serving shard.
	Lose   func(shard int)
	Logger *slog.Logger
}

// Controller claims and releases shards for one node.
type Controller struct {
	cfg  ControllerConfig
	meta Meta
	log  *slog.Logger
	boot string

	mu     sync.Mutex
	held   map[int]uint64 // shard -> epoch being served
	owners []Record       // last record read per shard

	beats   int
	lastHB  map[string]string
	changed map[string]time.Time
}

// NewController builds a controller; call Run.
func NewController(m Meta, cfg ControllerConfig) *Controller {
	if cfg.Interval == 0 {
		cfg.Interval = 500 * time.Millisecond
	}
	if cfg.DeadAfter == 0 {
		cfg.DeadAfter = 3 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Controller{cfg: cfg, meta: m, log: cfg.Logger.With("component", "ownership", "node", cfg.Me),
		boot: strconv.FormatInt(time.Now().UnixNano(), 36), held: map[int]uint64{},
		owners: make([]Record, cfg.Shards), lastHB: map[string]string{}, changed: map[string]time.Time{}}
}

// HeartbeatKey of a node in the metadata KV.
func HeartbeatKey(node string) string { return "node/" + node }

// Owner returns the last known owner of shard ("" if unknown or unowned).
func (c *Controller) Owner(shard int) Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.owners[shard]
}

// Held returns the shards this node serves and their epochs.
func (c *Controller) Held() map[int]uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[int]uint64, len(c.held))
	for k, v := range c.held {
		out[k] = v
	}
	return out
}

// Fenced reports that storage rejected a write for shard (ErrFenced):
// someone else acquired it. Stop serving now; the next round re-reads.
func (c *Controller) Fenced(shard int) {
	c.mu.Lock()
	_, ok := c.held[shard]
	delete(c.held, shard)
	c.mu.Unlock()
	if ok {
		c.log.Warn("fenced: stop serving shard", "shard", shard)
		c.cfg.Lose(shard)
	}
}

// Run executes rounds until ctx ends. On exit it does not release shards:
// a stopped node is indistinguishable from a dead one, and fencing makes
// any of its late writes harmless.
func (c *Controller) Run(ctx context.Context) {
	t := time.NewTicker(c.cfg.Interval)
	defer t.Stop()
	for {
		if err := c.Round(ctx); err != nil && ctx.Err() == nil {
			c.log.Warn("ownership round failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Round: heartbeat, observe peers, then reconcile every shard. The
// heartbeat write and the reads of every peer heartbeat and shard record
// are one KV op, so one Raft log entry per round when nothing changes
// (claims are separate CAS ops). The reads see the state right after the
// heartbeat, in a single linearization point.
func (c *Controller) Round(ctx context.Context) error {
	rctx, cancel := context.WithTimeout(ctx, 5*c.cfg.Interval+5*time.Second)
	defer cancel()
	c.beats++
	var others []string
	keys := make([]string, 0, len(c.cfg.Peers)+c.cfg.Shards)
	for _, p := range c.cfg.Peers {
		if p != c.cfg.Me {
			others = append(others, p)
			keys = append(keys, HeartbeatKey(p))
		}
	}
	for sh := 0; sh < c.cfg.Shards; sh++ {
		keys = append(keys, Key(sh))
	}
	res, err := c.meta.Do(rctx, kv.Op{Type: kv.Put, Key: HeartbeatKey(c.cfg.Me), Value: fmt.Sprintf("%s.%d", c.boot, c.beats), Also: keys})
	if err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	if len(res.Values) != len(keys) {
		return fmt.Errorf("heartbeat: got %d values for %d keys", len(res.Values), len(keys))
	}
	now := time.Now()
	alive := 1
	isAlive := map[string]bool{c.cfg.Me: true}
	for i, p := range others {
		v := res.Values[i]
		if last, seen := c.lastHB[p]; !seen || last != v {
			c.lastHB[p], c.changed[p] = v, now // first sighting counts as alive (grace)
		}
		if now.Sub(c.changed[p]) < c.cfg.DeadAfter {
			isAlive[p] = true
			alive++
		}
	}
	fair := (c.cfg.Shards + alive - 1) / alive
	for sh := 0; sh < c.cfg.Shards; sh++ {
		cur := res.Values[len(others)+sh]
		rec, err := Parse(cur)
		if err != nil {
			return err
		}
		c.mu.Lock()
		c.owners[sh] = rec
		heldEpoch, holding := c.held[sh]
		nHeld := len(c.held)
		c.mu.Unlock()

		if rec.Owner == c.cfg.Me {
			if !holding || heldEpoch != rec.Epoch {
				c.gain(sh, rec.Epoch)
			}
			continue
		}
		if holding {
			c.mu.Lock()
			delete(c.held, sh)
			c.mu.Unlock()
			c.log.Info("shard owned elsewhere: stop serving", "shard", sh, "owner", rec.String())
			c.cfg.Lose(sh)
		}
		if (rec.Owner == "" || !isAlive[rec.Owner]) && nHeld < fair {
			op := ClaimOp(sh, cur, rec, c.cfg.Me)
			res, err := c.meta.Do(rctx, op)
			if err != nil {
				return fmt.Errorf("claim shard %d: %w", sh, err)
			}
			if res.OK {
				nr, _ := Parse(op.Value)
				c.mu.Lock()
				c.owners[sh] = nr
				c.mu.Unlock()
				c.log.Info("claimed shard", "shard", sh, "from", rec.String(), "epoch", nr.Epoch)
				c.gain(sh, nr.Epoch)
			}
		}
	}
	return nil
}

func (c *Controller) gain(sh int, epoch uint64) {
	if err := c.cfg.Gain(sh, epoch); err != nil {
		c.log.Warn("could not start serving shard", "shard", sh, "epoch", epoch, "err", err)
		return
	}
	c.mu.Lock()
	c.held[sh] = epoch
	c.mu.Unlock()
}
