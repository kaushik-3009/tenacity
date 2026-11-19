package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
)

// ErrClosed is returned by Tx after the store was closed.
var ErrClosed = errors.New("store: closed")

// committer implements group commit (ADR-0020). Tx calls queue up while the
// previous batch is committing; the next batch runs all of them, in arrival
// order, inside one SQLite transaction, each under its own savepoint, and
// commits once. A call whose fn fails is rolled back to its savepoint alone
// and gets its own error; the others still commit. Every caller learns its
// outcome only after the COMMIT, so a nil error still means "durable".
// The committer works on any batchBackend (SQLite, Postgres).
//
// There is no timer: a batch is whatever queued during the previous commit,
// so a lone caller pays no extra latency (it runs as a plain transaction).
type committer struct {
	s     batchBackend
	max   int
	reqs  chan *txReq
	quit  chan struct{}
	exit  chan struct{} // closed when loop has returned
	done  sync.WaitGroup
	once  sync.Once
	stats struct {
		sync.Mutex
		batches, empty, relaxed, txs int64
		hist                         [8]int64 // batch sizes 1, 2-3, 4-7, ..., 128+
	}
}

type txReq struct {
	ctx     context.Context
	fn      func(Tx) error
	out     chan error
	relaxed bool // TxRelaxed: may commit without fsync (ADR-0021)
}

// batchBackend is a database the committer can batch transactions on.
type batchBackend interface {
	// canRelax reports whether a batch of TxRelaxed calls may commit
	// without waiting for a flush (ADR-0021).
	canRelax() bool
	// beginBatch opens a write transaction (with the fencing check).
	beginBatch(ctx context.Context, relaxed bool) (batchTx, error)
}

// batchTx is one open transaction of a batchBackend.
type batchTx interface {
	// savepoint, rollbackTo and release bracket each call of a batch. A
	// backend may defer a release and send it with the next statement.
	savepoint() error
	rollbackTo() error
	release() error
	storeTx() Tx
	// commit commits and reports whether the transaction changed anything
	// (true if unknown): a transaction that wrote nothing needs no flush.
	commit() (wrote bool, err error)
	rollback() error
}

// panicError carries a panic from fn back to the caller's goroutine.
type panicError struct{ v any }

func (p panicError) Error() string { return fmt.Sprintf("panic in transaction: %v", p.v) }

func newCommitter(s batchBackend, max int) *committer {
	if max <= 0 {
		max = 128
	}
	c := &committer{s: s, max: max, reqs: make(chan *txReq, max), quit: make(chan struct{}), exit: make(chan struct{})}
	c.done.Add(1)
	go c.loop()
	return c
}

func (c *committer) do(ctx context.Context, fn func(Tx) error, relaxed bool) error {
	r := &txReq{ctx: ctx, fn: fn, out: make(chan error, 1), relaxed: relaxed}
	select {
	case c.reqs <- r:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.quit:
		return ErrClosed
	}
	// Once queued, wait for the outcome even if ctx ends: the batch may
	// already be committing this call's writes.
	var err error
	select {
	case err = <-r.out:
	case <-c.exit:
		// Queued after the loop's final drain: it never ran.
		select {
		case err = <-r.out:
		default:
			err = ErrClosed
		}
	}
	var p panicError
	if errors.As(err, &p) {
		panic(p.v)
	}
	return err
}

func (c *committer) close() {
	c.once.Do(func() { close(c.quit) })
	c.done.Wait()
}

func (c *committer) loop() {
	defer c.done.Done()
	defer close(c.exit)
	batch := make([]*txReq, 0, c.max)
	for {
		select {
		case r := <-c.reqs:
			batch = append(batch[:0], r)
		case <-c.quit:
			for {
				select {
				case r := <-c.reqs:
					r.out <- ErrClosed
				default:
					return
				}
			}
		}
	fill:
		for len(batch) < c.max {
			select {
			case r := <-c.reqs:
				batch = append(batch, r)
			default:
				break fill
			}
		}
		wrote, relaxed := c.run(batch)
		c.record(len(batch), wrote, relaxed)
	}
}

func (c *committer) record(n int, wrote, relaxed bool) {
	c.stats.Lock()
	defer c.stats.Unlock()
	c.stats.batches++
	switch {
	case !wrote:
		c.stats.empty++
	case relaxed:
		c.stats.relaxed++
	}
	c.stats.txs += int64(n)
	b := 0
	for n > 1 && b < len(c.stats.hist)-1 {
		n >>= 1
		b++
	}
	c.stats.hist[b]++
}

// GroupStats reports group-commit counters (zero with NoGroupCommit).
type GroupStats struct {
	Batches int64    `json:"batches"`
	Empty   int64    `json:"empty"`   // batches that changed no rows: no WAL frames, so no fsync
	Relaxed int64    `json:"relaxed"` // batches that wrote but committed without fsync (ADR-0021)
	Txs     int64    `json:"txs"`
	Hist    [8]int64 `json:"batch_size_hist"` // sizes 1, 2-3, 4-7, 8-15, 16-31, 32-63, 64-127, 128+
}

// GroupStats returns the group-commit counters of this shard.
func (s *SQLite) GroupStats() GroupStats {
	if s.group == nil {
		return GroupStats{}
	}
	st := &s.group.stats
	st.Lock()
	defer st.Unlock()
	return GroupStats{Batches: st.batches, Empty: st.empty, Relaxed: st.relaxed, Txs: st.txs, Hist: st.hist}
}

// run executes one batch, delivers every outcome and reports whether the
// batch changed any rows.
func (c *committer) run(batch []*txReq) (wrote, relaxed bool) {
	// A batch commits without fsync only if every call in it allows that.
	relaxed = c.s.canRelax()
	for _, r := range batch {
		relaxed = relaxed && r.relaxed
	}
	if len(batch) == 1 {
		r := batch[0]
		err, w := c.callOnce(r, relaxed)
		r.out <- err
		return w, relaxed
	}
	results := make([]error, len(batch))
	fail := func(err error) {
		for _, r := range batch {
			r.out <- err
		}
	}
	tx, err := c.s.beginBatch(context.Background(), relaxed)
	if err != nil {
		fail(err)
		return false, false
	}
	for i, r := range batch {
		if err := r.ctx.Err(); err != nil {
			results[i] = err // gave up while queued: never ran
			continue
		}
		if err := tx.savepoint(); err != nil {
			_ = tx.rollback()
			fail(err)
			return false, false
		}
		if err := call(r.fn, tx.storeTx()); err != nil {
			results[i] = err
			if rerr := tx.rollbackTo(); rerr != nil {
				_ = tx.rollback()
				fail(fmt.Errorf("group commit: rollback to savepoint: %w", rerr))
				return
			}
		}
		if err := tx.release(); err != nil {
			_ = tx.rollback()
			fail(err)
			return false, false
		}
	}
	wrote, err = tx.commit()
	if err != nil {
		// Nothing in the batch is durable; calls that failed on their own
		// keep their own error.
		for i := range results {
			if results[i] == nil {
				results[i] = err
			}
		}
	}
	for i, r := range batch {
		r.out <- results[i]
	}
	return wrote, relaxed
}

// callOnce runs a lone request as a plain transaction.
func (c *committer) callOnce(r *txReq, relaxed bool) (err error, wrote bool) {
	if err := r.ctx.Err(); err != nil {
		return err, false
	}
	tx, err := c.s.beginBatch(r.ctx, relaxed)
	if err != nil {
		return err, false
	}
	if err := call(r.fn, tx.storeTx()); err != nil {
		_ = tx.rollback()
		return err, false
	}
	wrote, err = tx.commit()
	return err, wrote
}

// ---- SQLite as a batchBackend ----

func (s *SQLite) canRelax() bool { return s.relax }

func (s *SQLite) beginBatch(ctx context.Context, relaxed bool) (batchTx, error) {
	if err := s.setSync(relaxed); err != nil {
		return nil, err
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return nil, err
	}
	return sqliteBatch{tx: tx, tokenBase: s.tokenBase, before: totalChanges(tx)}, nil
}

type sqliteBatch struct {
	tx        *sql.Tx
	tokenBase int64
	before    int64 // total_changes() at begin
}

func (b sqliteBatch) exec(stmt string) error { _, err := b.tx.Exec(stmt); return err }
func (b sqliteBatch) savepoint() error       { return b.exec(`SAVEPOINT g`) }
func (b sqliteBatch) rollbackTo() error      { return b.exec(`ROLLBACK TO g`) }
func (b sqliteBatch) release() error         { return b.exec(`RELEASE g`) }
func (b sqliteBatch) storeTx() Tx            { return &sqliteTx{tx: b.tx, tokenBase: b.tokenBase} }

func (b sqliteBatch) commit() (bool, error) {
	wrote := b.before < 0 || totalChanges(b.tx) != b.before
	return wrote, b.tx.Commit()
}
func (b sqliteBatch) rollback() error { return b.tx.Rollback() }

// totalChanges is SQLite's count of rows changed on this connection; -1 if
// it cannot be read (then the batch counts as having written).
func totalChanges(q querier) int64 {
	var n int64
	if err := q.QueryRow(`SELECT total_changes()`).Scan(&n); err != nil {
		return -1
	}
	return n
}

// call runs fn, turning a panic into a panicError for the caller.
func call(fn func(Tx) error, tx Tx) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = panicError{v}
		}
	}()
	return fn(tx)
}
