package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/kaushik-3009/tenacity/api"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Postgres implements Store on one shard of a PostgreSQL database
// (ADR-0024). Each shard is its own schema with the same tables as a SQLite
// shard file, and is written through a single connection, so a transaction
// sees exactly the single-writer semantics the service was built on. Group
// commit (ADR-0020) batches concurrent Tx calls on that connection.
type Postgres struct {
	shard  int
	schema string
	wpool  *pgxpool.Pool // one connection: the shard's writer
	rpool  *pgxpool.Pool // reads outside transactions
	group  *committer

	fence        atomic.Uint64
	requireFence bool
	lockKey      int64 // advisory lock that orders writers against Acquire
	relax        bool
	// tokenBase is boot<<32, raised every time the writer connects. A
	// reconnect is how a Postgres restart shows up, and a restart is when
	// commits made with synchronous_commit=off can be lost (ADR-0021/0024).
	tokenBase atomic.Int64
}

// PostgresOptions configures OpenPostgres.
type PostgresOptions struct {
	// Namespace prefixes the schemas: <ns>_meta and <ns>_s0000, ... Default
	// "tenacity". Tests use a fresh namespace each.
	Namespace     string
	RequireFence  bool // as SQLiteOptions.RequireFence
	NoGroupCommit bool // each Tx is its own transaction
	MaxBatch      int  // Tx calls per group commit (default 128)
	NoRelaxedTx   bool // TxRelaxed commits like Tx
	// ReadConns is the pool size for reads outside transactions (default 2).
	ReadConns int32
}

const pgShardSchema = `
CREATE TABLE IF NOT EXISTS workflows (
  run_id            TEXT PRIMARY KEY,
  workflow_id       TEXT NOT NULL,
  tenant            TEXT NOT NULL,
  type              TEXT NOT NULL,
  task_queue        TEXT NOT NULL,
  status            TEXT NOT NULL,
  next_event_id     BIGINT NOT NULL,
  result            BYTEA,
  failure           BYTEA,
  last_task_failure BYTEA,
  created_at        BIGINT NOT NULL,
  updated_at        BIGINT NOT NULL,
  closed_at         BIGINT,
  parent            BYTEA
);
CREATE UNIQUE INDEX IF NOT EXISTS workflows_open_wfid ON workflows(workflow_id) WHERE status = 'RUNNING';
CREATE INDEX IF NOT EXISTS workflows_wfid_created ON workflows(workflow_id, created_at);
-- Retention (ADR-0029) deletes closed runs oldest-closed first.
CREATE INDEX IF NOT EXISTS workflows_closed ON workflows(closed_at) WHERE closed_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS events (
  run_id     TEXT NOT NULL,
  event_id   BIGINT NOT NULL,
  type       TEXT NOT NULL,
  payload    BYTEA NOT NULL,
  created_at BIGINT NOT NULL,
  PRIMARY KEY (run_id, event_id)
);

CREATE TABLE IF NOT EXISTS tasks (
  task_id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind               TEXT NOT NULL,
  task_queue         TEXT NOT NULL,
  tenant             TEXT NOT NULL,
  run_id             TEXT NOT NULL,
  workflow_id        TEXT NOT NULL,
  scheduled_event_id BIGINT NOT NULL,
  attempt            INTEGER NOT NULL,
  visible_at         BIGINT NOT NULL,
  lease_owner        TEXT,
  lease_token        BIGINT NOT NULL DEFAULT 0,
  lease_expires_at   BIGINT,
  started_at         BIGINT,
  payload            BYTEA,
  created_at         BIGINT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS tasks_one_wft_per_run ON tasks(run_id) WHERE kind = 'WORKFLOW';
CREATE INDEX IF NOT EXISTS tasks_poll ON tasks(kind, task_queue, visible_at) WHERE lease_owner IS NULL;
CREATE INDEX IF NOT EXISTS tasks_lease ON tasks(lease_expires_at) WHERE lease_owner IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_run ON tasks(run_id);

CREATE TABLE IF NOT EXISTS timers (
  run_id  TEXT NOT NULL,
  seq     BIGINT NOT NULL,
  fire_at BIGINT NOT NULL,
  PRIMARY KEY (run_id, seq)
);
CREATE INDEX IF NOT EXISTS timers_fire_at ON timers(fire_at);

-- Child workflows (ADR-0030); databases created before M17 lack the column.
ALTER TABLE workflows ADD COLUMN IF NOT EXISTS parent BYTEA;

-- Schedules (ADR-0030). body is the api.Schedule as JSON; next_fire_at is
-- NULL while paused.
CREATE TABLE IF NOT EXISTS schedules (
  schedule_id  TEXT PRIMARY KEY,
  next_fire_at BIGINT,
  body         BYTEA NOT NULL
);
CREATE INDEX IF NOT EXISTS schedules_due ON schedules(next_fire_at) WHERE next_fire_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS shard_meta (
  id    INTEGER PRIMARY KEY CHECK (id = 0),
  epoch BIGINT NOT NULL,
  owner TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS boot (
  id INTEGER PRIMARY KEY CHECK (id = 0),
  n  BIGINT NOT NULL
);
`

// pgSetupLock serialises schema setup across processes (cluster nodes may
// open a new database at once; CREATE ... IF NOT EXISTS races otherwise).
const pgSetupLock = 0x74656e6163697479 // "tenacity"

// errNeedShards: a new database needs a shard count.
var errNeedShards = errors.New("new database needs a shard count")

// PostgresSchema is the schema of shard i.
func PostgresSchema(ns string, i int) string { return fmt.Sprintf("%s_s%04d", ns, i) }

// OpenPostgres opens (creating if needed) the shards of a Tenacity
// database in Postgres. numShards = 0 means "whatever the database has";
// otherwise it must match the count fixed at creation (invariant I10).
func OpenPostgres(ctx context.Context, dsn string, numShards int, opts PostgresOptions) ([]*Postgres, ClusterMeta, error) {
	ns := opts.Namespace
	if ns == "" {
		ns = "tenacity"
	}
	if strings.ContainsAny(ns, `"; .`) || strings.ToLower(ns) != ns {
		return nil, ClusterMeta{}, fmt.Errorf("postgres namespace %q: use lower-case letters, digits and _", ns)
	}
	meta, err := pgSetup(ctx, dsn, ns, numShards)
	if err != nil {
		return nil, meta, err
	}
	out := make([]*Postgres, 0, meta.NumShards)
	for i := 0; i < meta.NumShards; i++ {
		p, err := openPostgresShard(ctx, dsn, ns, i, opts)
		if err != nil {
			ClosePostgres(out)
			return nil, meta, fmt.Errorf("shard %d: %w", i, err)
		}
		out = append(out, p)
	}
	return out, meta, nil
}

func pgSetup(ctx context.Context, dsn, ns string, numShards int) (ClusterMeta, error) {
	var meta ClusterMeta
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return meta, fmt.Errorf("connect: %w", err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		return meta, err
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, int64(pgSetupLock)); err != nil {
		return meta, err
	}
	metaSchema := ns + "_meta"
	if _, err := tx.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+metaSchema+`;
CREATE TABLE IF NOT EXISTS `+metaSchema+`.cluster (
  id INTEGER PRIMARY KEY CHECK (id = 0), format_version INTEGER NOT NULL, num_shards INTEGER NOT NULL, created_at BIGINT NOT NULL)`); err != nil {
		return meta, fmt.Errorf("meta schema: %w", err)
	}
	var created int64
	err = tx.QueryRow(ctx, `SELECT format_version, num_shards, created_at FROM `+metaSchema+`.cluster WHERE id = 0`).Scan(&meta.FormatVersion, &meta.NumShards, &created)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if numShards < 1 || numShards > MaxShards {
			return meta, fmt.Errorf("%w: 1..%d, got %d", errNeedShards, MaxShards, numShards)
		}
		meta = ClusterMeta{FormatVersion: 1, NumShards: numShards, CreatedAt: time.Now().UTC()}
		if _, err := tx.Exec(ctx, `INSERT INTO `+metaSchema+`.cluster (id, format_version, num_shards, created_at) VALUES (0, $1, $2, $3)`,
			meta.FormatVersion, meta.NumShards, meta.CreatedAt.UnixNano()); err != nil {
			return meta, err
		}
	case err != nil:
		return meta, err
	default:
		meta.CreatedAt = time.Unix(0, created).UTC()
		if numShards != 0 && numShards != meta.NumShards {
			return meta, fmt.Errorf("postgres namespace %s was created with %d shards; the shard count is fixed at creation (asked for %d)", ns, meta.NumShards, numShards)
		}
	}
	for i := 0; i < meta.NumShards; i++ {
		sc := PostgresSchema(ns, i)
		if _, err := tx.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+sc+`; SET LOCAL search_path TO `+sc+`;`+pgShardSchema); err != nil {
			return meta, fmt.Errorf("shard %d schema: %w", i, err)
		}
	}
	return meta, tx.Commit(ctx)
}

func openPostgresShard(ctx context.Context, dsn, ns string, i int, opts PostgresOptions) (*Postgres, error) {
	schema := PostgresSchema(ns, i)
	h := fnv.New64a()
	h.Write([]byte(schema))
	p := &Postgres{shard: i, schema: schema, requireFence: opts.RequireFence, lockKey: int64(h.Sum64()), relax: !opts.NoRelaxedTx}

	wcfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	wcfg.MaxConns, wcfg.MinConns = 1, 1
	wcfg.ConnConfig.RuntimeParams["search_path"] = schema
	wcfg.ConnConfig.RuntimeParams["application_name"] = "tenacity-w-" + schema
	wcfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		// Raise the boot counter (a synchronous commit) before this
		// connection serves any transaction.
		var n int64
		if err := c.QueryRow(ctx, `INSERT INTO boot (id, n) VALUES (0, 1) ON CONFLICT (id) DO UPDATE SET n = boot.n + 1 RETURNING n`).Scan(&n); err != nil {
			return fmt.Errorf("boot counter: %w", err)
		}
		for {
			cur := p.tokenBase.Load()
			if n<<32 <= cur || p.tokenBase.CompareAndSwap(cur, n<<32) {
				return nil
			}
		}
	}
	if p.wpool, err = pgxpool.NewWithConfig(ctx, wcfg); err != nil {
		return nil, err
	}
	rcfg, _ := pgxpool.ParseConfig(dsn)
	rcfg.MaxConns = opts.ReadConns
	if rcfg.MaxConns <= 0 {
		rcfg.MaxConns = 2
	}
	rcfg.ConnConfig.RuntimeParams["search_path"] = schema
	rcfg.ConnConfig.RuntimeParams["application_name"] = "tenacity-r-" + schema
	if p.rpool, err = pgxpool.NewWithConfig(ctx, rcfg); err != nil {
		p.wpool.Close()
		return nil, err
	}
	// Connect the writer now: setup errors surface here, and tokenBase is
	// set before the first transaction.
	if err := p.wpool.Ping(ctx); err != nil {
		p.Close()
		return nil, err
	}
	max := opts.MaxBatch
	if opts.NoGroupCommit {
		max = 1
	}
	p.group = newCommitter(p, max)
	return p, nil
}

// ClosePostgres closes every shard.
func ClosePostgres(ps []*Postgres) {
	for _, p := range ps {
		p.Close()
	}
}

// AsStoresPG converts to the interface slice the server takes.
func AsStoresPG(ps []*Postgres) []Store {
	out := make([]Store, len(ps))
	for i, p := range ps {
		out[i] = p
	}
	return out
}

// DropPostgresNamespace removes every schema of a namespace (tests).
func DropPostgresNamespace(ctx context.Context, dsn, ns string) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	rows, err := conn.Query(ctx, `SELECT nspname FROM pg_namespace WHERE nspname = $1 OR nspname LIKE $2`, ns+"_meta", ns+`\_s%`)
	if err != nil {
		return err
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, n := range names {
		if _, err := conn.Exec(ctx, `DROP SCHEMA `+n+` CASCADE`); err != nil {
			return err
		}
	}
	return nil
}

func (p *Postgres) Close() error {
	if p.group != nil {
		p.group.close()
	}
	if p.rpool != nil {
		p.rpool.Close()
	}
	if p.wpool != nil {
		p.wpool.Close()
	}
	return nil
}

func (p *Postgres) Tx(ctx context.Context, fn func(Tx) error) error {
	return p.group.do(ctx, fn, false)
}

// TxRelaxed commits with synchronous_commit=off: the commit is visible and
// survives a crash of the Tenacity process, but a crash of Postgres itself
// may roll it back. The writer's reconnect after such a crash raises the
// lease-token floor, as a reopen does for SQLite (ADR-0021, ADR-0024).
func (p *Postgres) TxRelaxed(ctx context.Context, fn func(Tx) error) error {
	return p.group.do(ctx, fn, true)
}

// GroupStats returns the group-commit counters of this shard.
func (p *Postgres) GroupStats() GroupStats {
	st := &p.group.stats
	st.Lock()
	defer st.Unlock()
	return GroupStats{Batches: st.batches, Empty: st.empty, Relaxed: st.relaxed, Txs: st.txs, Hist: st.hist}
}

// Acquire is SQLite.Acquire for a Postgres shard. Writers hold the shard's
// advisory lock in shared mode for their whole transaction and Acquire takes
// it exclusively, so no write commits between its fencing check and a
// concurrent Acquire.
func (p *Postgres) Acquire(ctx context.Context, owner string, epoch uint64) error {
	if epoch == 0 {
		return errors.New("store: epoch must be > 0")
	}
	tx, err := p.rpool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, p.lockKey); err != nil {
		return err
	}
	var cur uint64
	var curOwner string
	switch err := tx.QueryRow(ctx, `SELECT epoch, owner FROM shard_meta WHERE id = 0`).Scan(&cur, &curOwner); {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return err
	}
	if epoch < cur || (epoch == cur && owner != curOwner) {
		return fmt.Errorf("%w: acquire epoch %d by %q, shard is at epoch %d (%q)", ErrFenced, epoch, owner, cur, curOwner)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO shard_meta (id, epoch, owner) VALUES (0, $1, $2)
		ON CONFLICT (id) DO UPDATE SET epoch = excluded.epoch, owner = excluded.owner`, int64(epoch), owner); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	p.fence.Store(epoch)
	return nil
}

// Ownership returns the stored epoch and owner (0, "" if never acquired).
func (p *Postgres) Ownership(ctx context.Context) (uint64, string, error) {
	var e uint64
	var o string
	err := p.rpool.QueryRow(ctx, `SELECT epoch, owner FROM shard_meta WHERE id = 0`).Scan(&e, &o)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, "", nil
	}
	return e, o, err
}

// ---- batchBackend ----

func (p *Postgres) canRelax() bool { return p.relax }

func (p *Postgres) beginBatch(ctx context.Context, relaxed bool) (batchTx, error) {
	if p.requireFence && p.fence.Load() == 0 {
		return nil, fmt.Errorf("%w: shard not acquired by this node", ErrFenced)
	}
	conn, err := p.wpool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	b := &pgBatch{conn: conn, c: conn.Conn(), tokenBase: p.tokenBase.Load()}
	fail := func(err error) (batchTx, error) {
		_ = b.rollback()
		return nil, err
	}
	// Statements without arguments go out in one round trip (the simple
	// query protocol takes several statements at once).
	f := p.fence.Load()
	switch {
	case f != 0:
		// The shared advisory lock is held to commit. The epoch must be
		// read by a later statement: a statement's snapshot is taken before
		// it waits for the lock, so reading it in the same statement could
		// miss an Acquire that committed while we waited.
		if _, err := b.c.Exec(ctx, fmt.Sprintf(`BEGIN; SELECT pg_advisory_xact_lock_shared(%d), set_config('synchronous_commit', '%s', true)`,
			p.lockKey, syncMode(relaxed))); err != nil {
			return fail(fmt.Errorf("fencing lock: %w", err))
		}
		var cur uint64
		if err := b.c.QueryRow(ctx, `SELECT epoch FROM shard_meta WHERE id = 0`).Scan(&cur); err != nil {
			return fail(fmt.Errorf("fencing check: %w", err))
		}
		if cur != f {
			return fail(fmt.Errorf("%w: handle epoch %d, shard epoch %d", ErrFenced, f, cur))
		}
	case relaxed:
		if _, err := b.c.Exec(ctx, `BEGIN; SET LOCAL synchronous_commit TO off`); err != nil {
			return fail(err)
		}
	default:
		if _, err := b.c.Exec(ctx, `BEGIN`); err != nil {
			return fail(err)
		}
	}
	return b, nil
}

func syncMode(relaxed bool) string {
	if relaxed {
		return "off"
	}
	return "on"
}

// pgBatch is an open transaction on the shard's writer connection, driven
// with explicit statements so that several go out per round trip.
type pgBatch struct {
	conn      *pgxpool.Conn
	c         *pgx.Conn
	tokenBase int64
	released  bool // a RELEASE g is pending; it goes out with the next statement
	done      bool
}

func (b *pgBatch) savepoint() error {
	stmt := `SAVEPOINT g`
	if b.released {
		stmt, b.released = `RELEASE g; SAVEPOINT g`, false
	}
	_, err := b.c.Exec(bg, stmt)
	return err
}

func (b *pgBatch) rollbackTo() error {
	_, err := b.c.Exec(bg, `ROLLBACK TO g`)
	return err
}

// release is deferred: COMMIT releases every savepoint anyway.
func (b *pgBatch) release() error { b.released = true; return nil }

func (b *pgBatch) storeTx() Tx { return &pgTx{tx: b.c, tokenBase: b.tokenBase} }

// commit asks whether the transaction has an ID (it wrote, so its commit
// flushes WAL) and commits, in one round trip.
func (b *pgBatch) commit() (bool, error) {
	results, err := b.c.PgConn().Exec(bg, `SELECT pg_current_xact_id_if_assigned() IS NOT NULL; COMMIT`).ReadAll()
	if err != nil {
		_ = b.rollback()
		return false, err
	}
	b.finish()
	if len(results) != 2 || len(results[0].Rows) != 1 || len(results[0].Rows[0]) != 1 {
		return true, fmt.Errorf("commit: unexpected reply (%d results)", len(results))
	}
	if tag := results[1].CommandTag.String(); tag != "COMMIT" {
		// COMMIT of a failed transaction answers ROLLBACK.
		return false, fmt.Errorf("commit: transaction was rolled back (%s)", tag)
	}
	return string(results[0].Rows[0][0]) == "t", nil
}

func (b *pgBatch) rollback() error {
	if b.done {
		return nil
	}
	_, err := b.c.Exec(bg, `ROLLBACK`)
	if err != nil {
		// The connection is in an unknown state: do not reuse it.
		_ = b.c.Close(bg)
	}
	b.finish()
	return err
}

func (b *pgBatch) finish() {
	if !b.done {
		b.done = true
		b.conn.Release()
	}
}

// ---- reads outside transactions ----

func (p *Postgres) GetRunByWorkflowID(ctx context.Context, workflowID string) (Run, error) {
	return scanRun(p.rpool.QueryRow(ctx, `SELECT `+runCols+` FROM workflows WHERE workflow_id = $1 ORDER BY created_at DESC, run_id DESC LIMIT 1`, workflowID))
}

func (p *Postgres) ListRuns(ctx context.Context, f ListFilter) ([]Run, error) {
	if f.Limit <= 0 {
		f.Limit = 100
	}
	q, args := `SELECT `+runCols+` FROM workflows ORDER BY created_at DESC LIMIT $1`, []any{f.Limit}
	switch {
	case !f.ClosedBefore.IsZero():
		q, args = `SELECT `+runCols+` FROM workflows WHERE closed_at IS NOT NULL AND closed_at < $1 ORDER BY closed_at LIMIT $2`, []any{f.ClosedBefore.UnixNano(), f.Limit}
	case f.Status != "":
		q, args = `SELECT `+runCols+` FROM workflows WHERE status = $1 ORDER BY created_at DESC LIMIT $2`, []any{string(f.Status), f.Limit}
	}
	rows, err := p.rpool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return collect(rows, scanRun)
}

func (p *Postgres) ReadHistory(ctx context.Context, runID string) ([]api.Event, error) {
	return pgReadHistory(ctx, p.rpool, runID, 1)
}

func (p *Postgres) NextVisibleAt(ctx context.Context, kind TaskKind, queue string) (time.Time, bool, error) {
	var v *int64
	err := p.rpool.QueryRow(ctx, `SELECT MIN(visible_at) FROM tasks WHERE kind = $1 AND task_queue = $2 AND lease_owner IS NULL`, string(kind), queue).Scan(&v)
	if err != nil || v == nil {
		return time.Time{}, false, err
	}
	return time.Unix(0, *v), true, nil
}

func (p *Postgres) ListTasks(ctx context.Context, f TaskFilter) ([]Task, error) {
	q := `SELECT ` + taskCols + ` FROM tasks WHERE true`
	var args []any
	if f.LeaseOwner != "" {
		args = append(args, f.LeaseOwner)
		q += fmt.Sprintf(` AND lease_owner = $%d`, len(args))
	}
	if f.RunID != "" {
		args = append(args, f.RunID)
		q += fmt.Sprintf(` AND run_id = $%d`, len(args))
	}
	if f.Unleased {
		q += ` AND lease_owner IS NULL`
	}
	rows, err := p.rpool.Query(ctx, q+` ORDER BY task_id`, args...)
	if err != nil {
		return nil, err
	}
	return collect(rows, scanTask)
}

func (p *Postgres) NextTimer(ctx context.Context) (time.Time, bool, error) {
	var v *int64
	if err := p.rpool.QueryRow(ctx, `SELECT MIN(fire_at) FROM timers`).Scan(&v); err != nil || v == nil {
		return time.Time{}, false, err
	}
	return time.Unix(0, *v), true, nil
}

func (p *Postgres) ListTimers(ctx context.Context, runID string) ([]Timer, error) {
	q, args := `SELECT run_id, seq, fire_at FROM timers ORDER BY fire_at`, []any{}
	if runID != "" {
		q, args = `SELECT run_id, seq, fire_at FROM timers WHERE run_id = $1 ORDER BY fire_at`, []any{runID}
	}
	rows, err := p.rpool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return collect(rows, scanTimer)
}

func (p *Postgres) CountTimers(ctx context.Context) (int, error) {
	var n int
	err := p.rpool.QueryRow(ctx, `SELECT COUNT(*) FROM timers`).Scan(&n)
	return n, err
}

type pgQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func pgReadHistory(ctx context.Context, q pgQuerier, runID string, from int64) ([]api.Event, error) {
	rows, err := q.Query(ctx, `SELECT payload FROM events WHERE run_id = $1 AND event_id >= $2 ORDER BY event_id`, runID, from)
	if err != nil {
		return nil, err
	}
	return collect(rows, func(r rowScanner) (api.Event, error) {
		var b []byte
		var ev api.Event
		if err := r.Scan(&b); err != nil {
			return ev, err
		}
		return ev, json.Unmarshal(b, &ev)
	})
}

func collect[T any](rows pgx.Rows, scan func(rowScanner) (T, error)) ([]T, error) {
	defer rows.Close()
	var out []T
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func scanTimer(r rowScanner) (Timer, error) {
	var tm Timer
	var at int64
	err := r.Scan(&tm.RunID, &tm.Seq, &at)
	tm.FireAt = time.Unix(0, at)
	return tm, err
}

// ---- transaction ----

// pgConnQ is what a transaction needs from the connection.
type pgConnQ interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type pgTx struct {
	tx        pgConnQ
	tokenBase int64
}

var bg = context.Background()

func (t *pgTx) nextToken(cur int64) int64 { return max(cur+1, t.tokenBase) }

func (t *pgTx) exec1(sql string, args ...any) error {
	tag, err := t.tx.Exec(bg, sql, args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrConflict
	}
	return nil
}

func (t *pgTx) InsertRun(r Run) error {
	// ON CONFLICT instead of catching the unique violation: an error would
	// abort the whole Postgres transaction.
	pb, err := encodeParent(r.Parent)
	if err != nil {
		return err
	}
	tag, err := t.tx.Exec(bg, `INSERT INTO workflows (run_id, workflow_id, tenant, type, task_queue, status, next_event_id, created_at, updated_at, parent)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8,$9) ON CONFLICT (workflow_id) WHERE status = 'RUNNING' DO NOTHING`,
		r.RunID, r.WorkflowID, r.Tenant, r.WorkflowType, r.TaskQueue, string(r.Status), r.NextEventID, r.CreatedAt.UnixNano(), nullBytes(pb))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrAlreadyStarted
	}
	return nil
}

func (t *pgTx) GetRun(runID string) (Run, error) {
	return scanRun(t.tx.QueryRow(bg, `SELECT `+runCols+` FROM workflows WHERE run_id = $1`, runID))
}

func (t *pgTx) GetLatestRun(workflowID string) (Run, error) {
	return scanRun(t.tx.QueryRow(bg, `SELECT `+runCols+` FROM workflows WHERE workflow_id = $1 ORDER BY created_at DESC, run_id DESC LIMIT 1`, workflowID))
}

func (t *pgTx) CloseRun(runID string, status api.Status, result json.RawMessage, failure *api.Failure, now time.Time) error {
	fb, err := encodeFailure(failure)
	if err != nil {
		return err
	}
	return t.exec1(`UPDATE workflows SET status = $1, result = $2, failure = $3, closed_at = $4, updated_at = $4 WHERE run_id = $5 AND status = 'RUNNING'`,
		string(status), nullBytes(result), nullBytes(fb), now.UnixNano(), runID)
}

func (t *pgTx) SetLastTaskFailure(runID string, f *api.Failure, now time.Time) error {
	fb, err := encodeFailure(f)
	if err != nil {
		return err
	}
	_, err = t.tx.Exec(bg, `UPDATE workflows SET last_task_failure = $1, updated_at = $2 WHERE run_id = $3`, nullBytes(fb), now.UnixNano(), runID)
	return err
}

func (t *pgTx) AppendEvents(runID string, now time.Time, events []api.Event) ([]api.Event, error) {
	if len(events) == 0 {
		return nil, nil
	}
	var next int64
	if err := t.tx.QueryRow(bg, `SELECT next_event_id FROM workflows WHERE run_id = $1`, runID).Scan(&next); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	out := make([]api.Event, len(events))
	ids, types, payloads := make([]int64, len(events)), make([]string, len(events)), make([][]byte, len(events))
	for i, ev := range events {
		ev.ID = next + int64(i)
		ev.Time = now.UTC()
		b, err := json.Marshal(ev)
		if err != nil {
			return nil, err
		}
		out[i], ids[i], types[i], payloads[i] = ev, ev.ID, string(ev.Type), b
	}
	// One statement for all events.
	if _, err := t.tx.Exec(bg, `INSERT INTO events (run_id, event_id, type, payload, created_at)
		SELECT $1, u.id, u.ty, u.pl, $2 FROM unnest($3::bigint[], $4::text[], $5::bytea[]) AS u(id, ty, pl)`,
		runID, now.UnixNano(), ids, types, payloads); err != nil {
		return nil, err
	}
	if err := t.exec1(`UPDATE workflows SET next_event_id = $1, updated_at = $2 WHERE run_id = $3 AND next_event_id = $4`,
		next+int64(len(events)), now.UnixNano(), runID, next); err != nil {
		return nil, err
	}
	return out, nil
}

func (t *pgTx) HasEventsAfter(runID string, afterID int64, types []api.EventType) (bool, error) {
	if len(types) == 0 {
		return false, nil
	}
	ts := make([]string, len(types))
	for i, ty := range types {
		ts[i] = string(ty)
	}
	var exists bool
	err := t.tx.QueryRow(bg, `SELECT EXISTS (SELECT 1 FROM events WHERE run_id = $1 AND event_id > $2 AND type = ANY($3))`, runID, afterID, ts).Scan(&exists)
	return exists, err
}

func (t *pgTx) ReadHistory(runID string) ([]api.Event, error) {
	return pgReadHistory(bg, t.tx, runID, 1)
}

func (t *pgTx) ReadHistoryFrom(runID string, from int64) ([]api.Event, error) {
	return pgReadHistory(bg, t.tx, runID, from)
}

func (t *pgTx) InsertTask(task Task) (int64, error) {
	var id int64
	err := t.tx.QueryRow(bg, `INSERT INTO tasks (kind, task_queue, tenant, run_id, workflow_id, scheduled_event_id, attempt, visible_at, lease_owner, lease_token, lease_expires_at, payload, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) RETURNING task_id`,
		string(task.Kind), task.TaskQueue, task.Tenant, task.RunID, task.WorkflowID, task.ScheduledEventID, task.Attempt,
		task.VisibleAt.UnixNano(), nullOwner(task.LeaseOwner), task.LeaseToken, nullTime(task.LeaseExpiresAt), nullBytes(task.Payload), task.CreatedAt.UnixNano()).Scan(&id)
	return id, err
}

func (t *pgTx) EnsureWorkflowTask(run Run, now time.Time) (int64, bool, error) {
	var id int64
	err := t.tx.QueryRow(bg, `INSERT INTO tasks (kind, task_queue, tenant, run_id, workflow_id, scheduled_event_id, attempt, visible_at, created_at)
		VALUES ($1,$2,$3,$4,$5,0,1,$6,$6) ON CONFLICT (run_id) WHERE kind = 'WORKFLOW' DO NOTHING RETURNING task_id`,
		string(KindWorkflow), run.TaskQueue, run.Tenant, run.RunID, run.WorkflowID, now.UnixNano()).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	return id, err == nil, err
}

func (t *pgTx) GetTask(id int64) (Task, error) {
	return scanTask(t.tx.QueryRow(bg, `SELECT `+taskCols+` FROM tasks WHERE task_id = $1`, id))
}

func (t *pgTx) lease(task *Task, owner string, now, leaseUntil time.Time) error {
	task.LeaseOwner, task.LeaseExpiresAt, task.StartedAt = owner, leaseUntil, now
	task.LeaseToken = t.nextToken(task.LeaseToken)
	return t.exec1(`UPDATE tasks SET lease_owner = $1, lease_token = $2, lease_expires_at = $3, started_at = $4 WHERE task_id = $5 AND lease_owner IS NULL`,
		owner, task.LeaseToken, leaseUntil.UnixNano(), now.UnixNano(), task.ID)
}

func (t *pgTx) LeaseTask(id int64, owner string, now, leaseUntil time.Time) (*Task, bool, error) {
	task, err := t.GetTask(id)
	if errors.Is(err, ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if task.Leased() || task.VisibleAt.After(now) {
		return &task, false, nil
	}
	if err := t.lease(&task, owner, now, leaseUntil); err != nil {
		return nil, false, err
	}
	return &task, true, nil
}

func (t *pgTx) LeaseNextTask(kind TaskKind, queue, owner string, now, leaseUntil time.Time) (*Task, error) {
	task, err := scanTask(t.tx.QueryRow(bg, `SELECT `+taskCols+` FROM tasks WHERE kind = $1 AND task_queue = $2 AND lease_owner IS NULL AND visible_at <= $3 ORDER BY visible_at, task_id LIMIT 1`,
		string(kind), queue, now.UnixNano()))
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := t.lease(&task, owner, now, leaseUntil); err != nil {
		return nil, err
	}
	return &task, nil
}

func (t *pgTx) UpdateTask(task Task) error {
	return t.exec1(`UPDATE tasks SET attempt = $1, visible_at = $2, lease_owner = $3, lease_token = $4, lease_expires_at = $5, started_at = $6, payload = $7 WHERE task_id = $8`,
		task.Attempt, task.VisibleAt.UnixNano(), nullOwner(task.LeaseOwner), task.LeaseToken, nullTime(task.LeaseExpiresAt), nullTime(task.StartedAt), nullBytes(task.Payload), task.ID)
}

func (t *pgTx) DeleteTask(id int64) error {
	_, err := t.tx.Exec(bg, `DELETE FROM tasks WHERE task_id = $1`, id)
	return err
}

func (t *pgTx) DeleteRun(runID string) error {
	r, err := t.GetRun(runID)
	if err != nil {
		return err
	}
	if r.Status == api.StatusRunning {
		return ErrConflict
	}
	for _, q := range []string{`DELETE FROM events WHERE run_id = $1`, `DELETE FROM tasks WHERE run_id = $1`,
		`DELETE FROM timers WHERE run_id = $1`, `DELETE FROM workflows WHERE run_id = $1`} {
		if _, err := t.tx.Exec(bg, q, runID); err != nil {
			return err
		}
	}
	return nil
}

func (t *pgTx) DeleteRunTasks(runID string) error {
	_, err := t.tx.Exec(bg, `DELETE FROM tasks WHERE run_id = $1`, runID)
	return err
}

func (t *pgTx) ExpiredLeases(now time.Time, limit int) ([]Task, error) {
	rows, err := t.tx.Query(bg, `SELECT `+taskCols+` FROM tasks WHERE lease_owner IS NOT NULL AND lease_expires_at <= $1 ORDER BY lease_expires_at LIMIT $2`, now.UnixNano(), limit)
	if err != nil {
		return nil, err
	}
	return collect(rows, scanTask)
}

func (t *pgTx) InsertTimer(tm Timer) error {
	_, err := t.tx.Exec(bg, `INSERT INTO timers (run_id, seq, fire_at) VALUES ($1,$2,$3)`, tm.RunID, tm.Seq, tm.FireAt.UnixNano())
	return err
}

func (t *pgTx) DueTimers(now time.Time, limit int) ([]Timer, error) {
	rows, err := t.tx.Query(bg, `SELECT run_id, seq, fire_at FROM timers WHERE fire_at <= $1 ORDER BY fire_at LIMIT $2`, now.UnixNano(), limit)
	if err != nil {
		return nil, err
	}
	return collect(rows, scanTimer)
}

func (t *pgTx) DeleteTimer(runID string, seq int64) error {
	_, err := t.tx.Exec(bg, `DELETE FROM timers WHERE run_id = $1 AND seq = $2`, runID, seq)
	return err
}

func (t *pgTx) DeleteRunTimers(runID string) error {
	_, err := t.tx.Exec(bg, `DELETE FROM timers WHERE run_id = $1`, runID)
	return err
}

func (t *pgTx) EventsOfType(runID string, types []api.EventType) ([]api.Event, error) {
	if len(types) == 0 {
		return nil, nil
	}
	rows, err := t.tx.Query(bg, `SELECT payload FROM events WHERE run_id = $1 AND type = ANY($2) ORDER BY event_id`, runID, typeArgs(types))
	if err != nil {
		return nil, err
	}
	return collect(rows, func(r rowScanner) (api.Event, error) {
		var b []byte
		var ev api.Event
		if err := r.Scan(&b); err != nil {
			return ev, err
		}
		return ev, json.Unmarshal(b, &ev)
	})
}

func (t *pgTx) PutSchedule(s api.Schedule) error {
	next, body, err := scheduleRow(s)
	if err != nil {
		return err
	}
	_, err = t.tx.Exec(bg, `INSERT INTO schedules (schedule_id, next_fire_at, body) VALUES ($1,$2,$3)
		ON CONFLICT (schedule_id) DO UPDATE SET next_fire_at = EXCLUDED.next_fire_at, body = EXCLUDED.body`, s.ScheduleID, next, body)
	return err
}

func (t *pgTx) GetSchedule(id string) (api.Schedule, error) {
	var body []byte
	if err := t.tx.QueryRow(bg, `SELECT body FROM schedules WHERE schedule_id = $1`, id).Scan(&body); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return api.Schedule{}, ErrNotFound
		}
		return api.Schedule{}, err
	}
	return decodeSchedule(body)
}

func (t *pgTx) DeleteSchedule(id string) error {
	tag, err := t.tx.Exec(bg, `DELETE FROM schedules WHERE schedule_id = $1`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (t *pgTx) DueSchedules(now time.Time, limit int) ([]api.Schedule, error) {
	rows, err := t.tx.Query(bg, `SELECT body FROM schedules WHERE next_fire_at IS NOT NULL AND next_fire_at <= $1 ORDER BY next_fire_at LIMIT $2`, now.UnixNano(), limit)
	if err != nil {
		return nil, err
	}
	return collect(rows, pgScanSchedule)
}

func (p *Postgres) ListSchedules(ctx context.Context) ([]api.Schedule, error) {
	rows, err := p.rpool.Query(ctx, `SELECT body FROM schedules ORDER BY schedule_id`)
	if err != nil {
		return nil, err
	}
	return collect(rows, pgScanSchedule)
}

func pgScanSchedule(r rowScanner) (api.Schedule, error) {
	var body []byte
	if err := r.Scan(&body); err != nil {
		return api.Schedule{}, err
	}
	return decodeSchedule(body)
}
