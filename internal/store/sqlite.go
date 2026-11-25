package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kaushik-3009/tenacity/api"

	_ "modernc.org/sqlite" // pure-Go SQLite driver (no cgo)
)

const schema = `
CREATE TABLE IF NOT EXISTS workflows (
  run_id            TEXT PRIMARY KEY,
  workflow_id       TEXT NOT NULL,
  tenant            TEXT NOT NULL,
  type              TEXT NOT NULL,
  task_queue        TEXT NOT NULL,
  status            TEXT NOT NULL,
  next_event_id     INTEGER NOT NULL,
  result            BLOB,
  failure           BLOB,
  last_task_failure BLOB,
  created_at        INTEGER NOT NULL,
  updated_at        INTEGER NOT NULL,
  closed_at         INTEGER,
  parent            BLOB
);
CREATE UNIQUE INDEX IF NOT EXISTS workflows_open_wfid ON workflows(workflow_id) WHERE status = 'RUNNING';
CREATE INDEX IF NOT EXISTS workflows_wfid_created ON workflows(workflow_id, created_at);
-- Retention (ADR-0029) deletes closed runs oldest-closed first.
CREATE INDEX IF NOT EXISTS workflows_closed ON workflows(closed_at) WHERE closed_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS events (
  run_id     TEXT NOT NULL,
  event_id   INTEGER NOT NULL,
  type       TEXT NOT NULL,
  payload    BLOB NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (run_id, event_id)
) WITHOUT ROWID;

-- AUTOINCREMENT: task IDs are never reused, so (task_id, lease_token) is a
-- globally unique fencing token even after tasks are deleted.
CREATE TABLE IF NOT EXISTS tasks (
  task_id            INTEGER PRIMARY KEY AUTOINCREMENT,
  kind               TEXT NOT NULL,
  task_queue         TEXT NOT NULL,
  tenant             TEXT NOT NULL,
  run_id             TEXT NOT NULL,
  workflow_id        TEXT NOT NULL,
  scheduled_event_id INTEGER NOT NULL,
  attempt            INTEGER NOT NULL,
  visible_at         INTEGER NOT NULL,
  lease_owner        TEXT,
  lease_token        INTEGER NOT NULL DEFAULT 0,
  lease_expires_at   INTEGER,
  started_at         INTEGER,
  payload            BLOB,
  created_at         INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS tasks_one_wft_per_run ON tasks(run_id) WHERE kind = 'WORKFLOW';
CREATE INDEX IF NOT EXISTS tasks_poll ON tasks(kind, task_queue, visible_at) WHERE lease_owner IS NULL;
CREATE INDEX IF NOT EXISTS tasks_lease ON tasks(lease_expires_at) WHERE lease_owner IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_run ON tasks(run_id);

-- Durable timers. The B-tree on fire_at makes "find due timers" O(log n + due)
-- regardless of how many are pending; pending timers are never held in memory.
CREATE TABLE IF NOT EXISTS timers (
  run_id  TEXT NOT NULL,
  seq     INTEGER NOT NULL,
  fire_at INTEGER NOT NULL,
  PRIMARY KEY (run_id, seq)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS timers_fire_at ON timers(fire_at);

-- Schedules (ADR-0030). body is the api.Schedule as JSON; next_fire_at is
-- NULL while paused.
CREATE TABLE IF NOT EXISTS schedules (
  schedule_id  TEXT PRIMARY KEY,
  next_fire_at INTEGER,
  body         BLOB NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS schedules_due ON schedules(next_fire_at) WHERE next_fire_at IS NOT NULL;

-- Shard ownership fencing (ADR-0013). One row. A node that claims the shard
-- in the metadata store (epoch from Raft) raises epoch here before serving;
-- every write transaction of a fenced handle re-checks it, so a deposed
-- owner's writes fail instead of interleaving with the new owner's.
CREATE TABLE IF NOT EXISTS shard_meta (
  id    INTEGER PRIMARY KEY CHECK (id = 0),
  epoch INTEGER NOT NULL,
  owner TEXT NOT NULL
);

-- Boot counter, raised (durably) every time the file is opened. Lease tokens
-- issued during boot n are >= n<<32, so a lease that was committed without
-- an fsync and lost to a power failure is never issued again with the same
-- token (ADR-0021).
CREATE TABLE IF NOT EXISTS boot (
  id INTEGER PRIMARY KEY CHECK (id = 0),
  n  INTEGER NOT NULL
);
`

// SQLiteOptions configures OpenSQLite.
type SQLiteOptions struct {
	// Synchronous is the SQLite synchronous pragma. "FULL" (default) is
	// required for the durability claims in DESIGN.md; tests may use "OFF".
	Synchronous string
	// RequireFence (cluster mode): refuse write transactions (ErrFenced)
	// until Acquire has succeeded on this handle, so a node can never write
	// a shard it was not given, even through a bug in its ownership checks.
	RequireFence bool
	// NoGroupCommit turns off group commit (ADR-0020), which is on by
	// default: concurrent Tx calls run back to back inside one SQLite
	// transaction (one savepoint each) and commit with one fsync. Each Tx
	// still returns only after its writes are durable.
	NoGroupCommit bool
	// MaxBatch caps the Tx calls per group commit (default 128).
	MaxBatch int
	// NoRelaxedTx makes TxRelaxed a plain Tx: every commit is synced at the
	// Synchronous level (for A/B measurements of ADR-0021).
	NoRelaxedTx bool
}

// SQLite implements Store on a single SQLite file.
type SQLite struct {
	db *sql.DB
	// fence is the ownership epoch this handle holds (0 = unfenced: the
	// single-node mode, where no other process may open the file).
	fence        atomic.Uint64
	requireFence bool
	group        *committer // nil with NoGroupCommit

	// tokenBase is boot<<32: the floor for lease tokens issued by this handle.
	tokenBase int64

	// Relaxed commits (ADR-0021): sync is the configured synchronous level;
	// relax is true when TxRelaxed may commit at NORMAL instead. normal is
	// the connection's current level (true = NORMAL); syncMu serialises the
	// pragma switch with the transaction on the path without group commit.
	sync   string
	relax  bool
	normal bool
	syncMu sync.Mutex
}

// OpenSQLite opens (creating if needed) the database at path.
func OpenSQLite(path string, opts SQLiteOptions) (*SQLite, error) {
	if opts.Synchronous == "" {
		opts.Synchronous = "FULL"
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous("+opts.Synchronous+")")
	q.Add("_pragma", "busy_timeout(10000)")
	q.Add("_txlock", "immediate")
	// Escape the URI delimiters: a "#" or "?" in the path would otherwise end
	// it (SQLite decodes %HH in file: URIs).
	esc := strings.NewReplacer("%", "%25", "#", "%23", "?", "%3F").Replace(filepath.ToSlash(abs))
	dsn := "file:" + esc + "?" + q.Encode()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// SQLite allows one writer. A single connection serialises all access,
	// which makes every Tx trivially serializable and avoids SQLITE_BUSY.
	// Throughput consequence is documented in ADR-0002.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	boot, err := setup(db)
	if err != nil {
		db.Close()
		return nil, err
	}
	level := strings.ToUpper(opts.Synchronous)
	s := &SQLite{db: db, requireFence: opts.RequireFence, tokenBase: boot << 32, sync: level,
		relax: !opts.NoRelaxedTx && (level == "FULL" || level == "EXTRA" || level == "2" || level == "3")}
	if !opts.NoGroupCommit {
		s.group = newCommitter(s, opts.MaxBatch)
	}
	return s, nil
}

// setup applies the schema and migrations in one BEGIN IMMEDIATE transaction.
// Several processes may open a new file at once (cluster nodes starting
// together). Auto-commit DDL that upgrades a read lock to a write lock, and
// the first switch to WAL mode, can fail with SQLITE_BUSY without consulting
// busy_timeout, so the whole setup is retried on "locked" errors.
// It returns the new boot number.
func setup(db *sql.DB) (int64, error) {
	var err error
	var boot int64
	for attempt := 0; attempt < 100; attempt++ {
		if boot, err = setupOnce(db); err == nil || !isLocked(err) {
			return boot, err
		}
		time.Sleep(time.Duration(10+attempt*5) * time.Millisecond)
	}
	return 0, err
}

func setupOnce(db *sql.DB) (int64, error) {
	tx, err := db.Begin() // BEGIN IMMEDIATE (_txlock), which honours busy_timeout
	if err != nil {
		return 0, fmt.Errorf("apply schema: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(schema); err != nil {
		return 0, fmt.Errorf("apply schema: %w", err)
	}
	if err := migrate(tx); err != nil {
		return 0, fmt.Errorf("migrate: %w", err)
	}
	var boot int64
	if err := tx.QueryRow(`INSERT INTO boot(id, n) VALUES (0, 1) ON CONFLICT(id) DO UPDATE SET n = n + 1 RETURNING n`).Scan(&boot); err != nil {
		return 0, fmt.Errorf("boot counter: %w", err)
	}
	return boot, tx.Commit() // at the configured synchronous level, so durable at FULL
}

func isLocked(err error) bool {
	s := err.Error()
	return strings.Contains(s, "SQLITE_BUSY") || strings.Contains(s, "database is locked")
}

// schemaVersion is stored in PRAGMA user_version.
//
//	1: M1 schema
//	2: tasks.started_at (attempt start, caps heartbeat lease extension)
//	3: timers table (created by the schema script; no data migration)
//	4: shard_meta table (created by the schema script; no data migration)
//	5: boot table (created by the schema script; no data migration)
//	6: workflows_closed index (created by the schema script; no data migration)
//	7: workflows.parent (child workflows) and the schedules table (ADR-0030)
const schemaVersion = 7

// migrate upgrades databases created by older versions. Fresh databases
// already have the latest schema from CREATE TABLE and only get stamped.
func migrate(db interface {
	Exec(string, ...any) (sql.Result, error)
	QueryRow(string, ...any) *sql.Row
}) error {
	var v int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&v); err != nil {
		return err
	}
	if v >= schemaVersion {
		return nil
	}
	for _, c := range []struct{ table, column, ddl string }{
		{"tasks", "started_at", `ALTER TABLE tasks ADD COLUMN started_at INTEGER`},
		{"workflows", "parent", `ALTER TABLE workflows ADD COLUMN parent BLOB`},
	} {
		var has bool
		if err := db.QueryRow(`SELECT COUNT(*) > 0 FROM pragma_table_info(?) WHERE name = ?`, c.table, c.column).Scan(&has); err != nil {
			return err
		}
		if !has {
			if _, err := db.Exec(c.ddl); err != nil {
				return err
			}
		}
	}
	_, err := db.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion))
	return err
}

// Pragma returns a pragma value (used by tests to verify durability settings).
func (s *SQLite) Pragma(name string) (string, error) {
	var v string
	err := s.db.QueryRow("PRAGMA " + name).Scan(&v)
	return v, err
}

func (s *SQLite) Close() error {
	if s.group != nil {
		s.group.close()
	}
	return s.db.Close()
}

// Acquire makes this handle the shard's writer at epoch (from the metadata
// store's ownership record). It succeeds iff epoch is above the stored epoch,
// or equal with the same owner (idempotent re-acquire after a restart).
// From then on every Tx re-checks the stored epoch and fails with ErrFenced
// once a higher epoch has been acquired by anyone.
func (s *SQLite) Acquire(ctx context.Context, owner string, epoch uint64) error {
	if epoch == 0 {
		return errors.New("store: epoch must be > 0")
	}
	tx, err := s.db.BeginTx(ctx, nil) // BEGIN IMMEDIATE: holds the write lock
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var cur uint64
	var curOwner string
	switch err := tx.QueryRow(`SELECT epoch, owner FROM shard_meta WHERE id = 0`).Scan(&cur, &curOwner); {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return err
	}
	if epoch < cur || (epoch == cur && owner != curOwner) {
		return fmt.Errorf("%w: acquire epoch %d by %q, shard is at epoch %d (%q)", ErrFenced, epoch, owner, cur, curOwner)
	}
	if _, err := tx.Exec(`INSERT INTO shard_meta(id, epoch, owner) VALUES (0, ?, ?)
		ON CONFLICT(id) DO UPDATE SET epoch = excluded.epoch, owner = excluded.owner`, epoch, owner); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.fence.Store(epoch)
	return nil
}

// Ownership returns the stored epoch and owner (0, "" if never acquired).
func (s *SQLite) Ownership(ctx context.Context) (uint64, string, error) {
	var e uint64
	var o string
	err := s.db.QueryRowContext(ctx, `SELECT epoch, owner FROM shard_meta WHERE id = 0`).Scan(&e, &o)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", nil
	}
	return e, o, err
}

func (s *SQLite) Tx(ctx context.Context, fn func(Tx) error) error {
	if s.group != nil {
		return s.group.do(ctx, fn, false)
	}
	return s.txOnce(ctx, fn, false)
}

// TxRelaxed is Tx for writes the system can afford to lose on power failure
// (leases, heartbeats; ADR-0021). At FULL it commits at NORMAL: no fsync, so
// a power failure may roll it back, but a process crash cannot (the WAL
// frames are already with the OS), and the next synced commit makes it
// durable too. Reads and atomicity are the same as Tx.
func (s *SQLite) TxRelaxed(ctx context.Context, fn func(Tx) error) error {
	if s.group != nil {
		return s.group.do(ctx, fn, true)
	}
	return s.txOnce(ctx, fn, true)
}

// setSync puts the connection at NORMAL (relaxed) or the configured level.
// Only called between transactions by the single writer (the committer, or
// txOnce under syncMu).
func (s *SQLite) setSync(relaxed bool) error {
	want := relaxed && s.relax
	if want == s.normal {
		return nil
	}
	level := s.sync
	if want {
		level = "NORMAL"
	}
	if _, err := s.db.Exec(`PRAGMA synchronous = ` + level); err != nil {
		return fmt.Errorf("set synchronous %s: %w", level, err)
	}
	s.normal = want
	return nil
}

// txOnce runs fn in its own transaction (one commit, one fsync).
func (s *SQLite) txOnce(ctx context.Context, fn func(Tx) error, relaxed bool) error {
	if s.relax {
		s.syncMu.Lock()
		defer s.syncMu.Unlock()
		if err := s.setSync(relaxed); err != nil {
			return err
		}
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	if err := fn(&sqliteTx{tx: tx, tokenBase: s.tokenBase}); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// begin opens a write transaction and runs the fencing check in it. The
// check runs inside the same IMMEDIATE transaction as the writes, so no
// Acquire can commit between the check and the writes.
func (s *SQLite) begin(ctx context.Context) (*sql.Tx, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if s.requireFence && s.fence.Load() == 0 {
		_ = tx.Rollback()
		return nil, fmt.Errorf("%w: shard not acquired by this node", ErrFenced)
	}
	if f := s.fence.Load(); f != 0 {
		var cur uint64
		if err := tx.QueryRow(`SELECT epoch FROM shard_meta WHERE id = 0`).Scan(&cur); err != nil {
			_ = tx.Rollback()
			return nil, fmt.Errorf("fencing check: %w", err)
		}
		if cur != f {
			_ = tx.Rollback()
			return nil, fmt.Errorf("%w: handle epoch %d, shard epoch %d", ErrFenced, f, cur)
		}
	}
	return tx, nil
}

// querier is satisfied by *sql.DB and *sql.Tx.
type querier interface {
	QueryRow(query string, args ...any) *sql.Row
	Query(query string, args ...any) (*sql.Rows, error)
	Exec(query string, args ...any) (sql.Result, error)
}

func (s *SQLite) GetRunByWorkflowID(ctx context.Context, workflowID string) (Run, error) {
	return scanRun(s.db.QueryRowContext(ctx, `SELECT `+runCols+` FROM workflows WHERE workflow_id = ? ORDER BY created_at DESC, run_id DESC LIMIT 1`, workflowID))
}

func (s *SQLite) ListRuns(ctx context.Context, f ListFilter) ([]Run, error) {
	if f.Limit <= 0 {
		f.Limit = 100
	}
	q := `SELECT ` + runCols + ` FROM workflows`
	args := []any{}
	switch {
	case !f.ClosedBefore.IsZero():
		q += ` WHERE closed_at IS NOT NULL AND closed_at < ? ORDER BY closed_at LIMIT ?`
		args = append(args, f.ClosedBefore.UnixNano())
	case f.Status != "":
		q += ` WHERE status = ? ORDER BY created_at DESC LIMIT ?`
		args = append(args, string(f.Status))
	default:
		q += ` ORDER BY created_at DESC LIMIT ?`
	}
	args = append(args, f.Limit)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *SQLite) ReadHistory(ctx context.Context, runID string) ([]api.Event, error) {
	return readHistory(s.db, runID, 1)
}

func (s *SQLite) NextVisibleAt(ctx context.Context, kind TaskKind, queue string) (time.Time, bool, error) {
	var v sql.NullInt64
	err := s.db.QueryRowContext(ctx, `SELECT MIN(visible_at) FROM tasks WHERE kind = ? AND task_queue = ? AND lease_owner IS NULL`, string(kind), queue).Scan(&v)
	if err != nil || !v.Valid {
		return time.Time{}, false, err
	}
	return time.Unix(0, v.Int64), true, nil
}

// ---- transaction ----

type sqliteTx struct {
	tx        *sql.Tx
	tokenBase int64 // floor for new lease tokens (boot<<32)
}

// nextToken is the lease token after cur: never below this boot's floor.
func (t *sqliteTx) nextToken(cur int64) int64 { return max(cur+1, t.tokenBase) }

const runCols = `run_id, workflow_id, tenant, type, task_queue, status, next_event_id, result, failure, last_task_failure, created_at, updated_at, closed_at, parent`

type rowScanner interface{ Scan(dest ...any) error }

func scanRun(row rowScanner) (Run, error) {
	var r Run
	var status string
	var result, failure, ltf, parent []byte
	var created, updated int64
	var closed sql.NullInt64
	err := row.Scan(&r.RunID, &r.WorkflowID, &r.Tenant, &r.WorkflowType, &r.TaskQueue, &status, &r.NextEventID, &result, &failure, &ltf, &created, &updated, &closed, &parent)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, ErrNotFound
	}
	if err != nil {
		return Run{}, err
	}
	r.Status = api.Status(status)
	if len(result) > 0 {
		r.Result = json.RawMessage(result)
	}
	if r.Failure, err = decodeFailure(failure); err != nil {
		return Run{}, err
	}
	if r.LastTaskFailure, err = decodeFailure(ltf); err != nil {
		return Run{}, err
	}
	r.CreatedAt = time.Unix(0, created)
	r.UpdatedAt = time.Unix(0, updated)
	if closed.Valid {
		t := time.Unix(0, closed.Int64)
		r.ClosedAt = &t
	}
	if len(parent) > 0 {
		r.Parent = &api.ParentRef{}
		if err := json.Unmarshal(parent, r.Parent); err != nil {
			return Run{}, err
		}
	}
	return r, nil
}

func encodeParent(p *api.ParentRef) ([]byte, error) {
	if p == nil {
		return nil, nil
	}
	return json.Marshal(p)
}

func decodeSchedule(b []byte) (api.Schedule, error) {
	var s api.Schedule
	err := json.Unmarshal(b, &s)
	return s, err
}

// scheduleRow is a schedule's columns: next_fire_at is NULL while paused.
func scheduleRow(s api.Schedule) (next *int64, body []byte, err error) {
	if !s.Paused && s.NextFireAt != nil {
		n := s.NextFireAt.UnixNano()
		next = &n
	}
	body, err = json.Marshal(s)
	return next, body, err
}

// typeArgs converts event types to query arguments.
func typeArgs(types []api.EventType) []string {
	out := make([]string, len(types))
	for i, t := range types {
		out[i] = string(t)
	}
	return out
}

func decodeFailure(b []byte) (*api.Failure, error) {
	if len(b) == 0 {
		return nil, nil
	}
	var f api.Failure
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

func encodeFailure(f *api.Failure) ([]byte, error) {
	if f == nil {
		return nil, nil
	}
	return json.Marshal(f)
}

func (t *sqliteTx) InsertRun(r Run) error {
	pb, err := encodeParent(r.Parent)
	if err != nil {
		return err
	}
	_, err = t.tx.Exec(`INSERT INTO workflows (run_id, workflow_id, tenant, type, task_queue, status, next_event_id, created_at, updated_at, parent) VALUES (?,?,?,?,?,?,?,?,?,?)`,
		r.RunID, r.WorkflowID, r.Tenant, r.WorkflowType, r.TaskQueue, string(r.Status), r.NextEventID, r.CreatedAt.UnixNano(), r.CreatedAt.UnixNano(), pb)
	if err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed: workflows.workflow_id") {
		return ErrAlreadyStarted
	}
	return err
}

func (t *sqliteTx) GetRun(runID string) (Run, error) {
	return scanRun(t.tx.QueryRow(`SELECT `+runCols+` FROM workflows WHERE run_id = ?`, runID))
}

func (t *sqliteTx) GetLatestRun(workflowID string) (Run, error) {
	return scanRun(t.tx.QueryRow(`SELECT `+runCols+` FROM workflows WHERE workflow_id = ? ORDER BY created_at DESC, run_id DESC LIMIT 1`, workflowID))
}

func (t *sqliteTx) CloseRun(runID string, status api.Status, result json.RawMessage, failure *api.Failure, now time.Time) error {
	fb, err := encodeFailure(failure)
	if err != nil {
		return err
	}
	var rb []byte
	if len(result) > 0 {
		rb = result
	}
	res, err := t.tx.Exec(`UPDATE workflows SET status = ?, result = ?, failure = ?, closed_at = ?, updated_at = ? WHERE run_id = ? AND status = 'RUNNING'`,
		string(status), rb, fb, now.UnixNano(), now.UnixNano(), runID)
	if err != nil {
		return err
	}
	return expectOne(res)
}

func (t *sqliteTx) SetLastTaskFailure(runID string, f *api.Failure, now time.Time) error {
	fb, err := encodeFailure(f)
	if err != nil {
		return err
	}
	_, err = t.tx.Exec(`UPDATE workflows SET last_task_failure = ?, updated_at = ? WHERE run_id = ?`, fb, now.UnixNano(), runID)
	return err
}

func (t *sqliteTx) AppendEvents(runID string, now time.Time, events []api.Event) ([]api.Event, error) {
	if len(events) == 0 {
		return nil, nil
	}
	var next int64
	if err := t.tx.QueryRow(`SELECT next_event_id FROM workflows WHERE run_id = ?`, runID).Scan(&next); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	out := make([]api.Event, len(events))
	for i, ev := range events {
		ev.ID = next + int64(i)
		ev.Time = now.UTC()
		payload, err := json.Marshal(ev)
		if err != nil {
			return nil, err
		}
		if _, err := t.tx.Exec(`INSERT INTO events (run_id, event_id, type, payload, created_at) VALUES (?,?,?,?,?)`,
			runID, ev.ID, string(ev.Type), payload, now.UnixNano()); err != nil {
			return nil, err
		}
		out[i] = ev
	}
	// Compare-and-swap on next_event_id (ADR-0002). With SQLite's single
	// writer this cannot fail today; it is the portable guard for backends
	// with concurrent writers.
	res, err := t.tx.Exec(`UPDATE workflows SET next_event_id = ?, updated_at = ? WHERE run_id = ? AND next_event_id = ?`,
		next+int64(len(events)), now.UnixNano(), runID, next)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return nil, ErrConflict
	}
	return out, nil
}

func (t *sqliteTx) HasEventsAfter(runID string, afterID int64, types []api.EventType) (bool, error) {
	if len(types) == 0 {
		return false, nil
	}
	ph := strings.TrimSuffix(strings.Repeat("?,", len(types)), ",")
	args := []any{runID, afterID}
	for _, ty := range types {
		args = append(args, string(ty))
	}
	var exists bool
	err := t.tx.QueryRow(`SELECT EXISTS (SELECT 1 FROM events WHERE run_id = ? AND event_id > ? AND type IN (`+ph+`))`, args...).Scan(&exists)
	return exists, err
}

func (t *sqliteTx) ReadHistory(runID string) ([]api.Event, error) { return readHistory(t.tx, runID, 1) }

func (t *sqliteTx) ReadHistoryFrom(runID string, from int64) ([]api.Event, error) {
	return readHistory(t.tx, runID, from)
}

func readHistory(q querier, runID string, from int64) ([]api.Event, error) {
	rows, err := q.Query(`SELECT payload FROM events WHERE run_id = ? AND event_id >= ? ORDER BY event_id`, runID, from)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []api.Event
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		var ev api.Event
		if err := json.Unmarshal(b, &ev); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

const taskCols = `task_id, kind, task_queue, tenant, run_id, workflow_id, scheduled_event_id, attempt, visible_at, lease_owner, lease_token, lease_expires_at, started_at, payload, created_at`

func scanTask(row rowScanner) (Task, error) {
	var t Task
	var kind string
	var visible, created int64
	var owner sql.NullString
	var expires, started sql.NullInt64
	var payload []byte
	err := row.Scan(&t.ID, &kind, &t.TaskQueue, &t.Tenant, &t.RunID, &t.WorkflowID, &t.ScheduledEventID, &t.Attempt, &visible, &owner, &t.LeaseToken, &expires, &started, &payload, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, ErrNotFound
	}
	if err != nil {
		return Task{}, err
	}
	t.Kind = TaskKind(kind)
	t.VisibleAt = time.Unix(0, visible)
	t.CreatedAt = time.Unix(0, created)
	t.LeaseOwner = owner.String
	if expires.Valid {
		t.LeaseExpiresAt = time.Unix(0, expires.Int64)
	}
	if started.Valid {
		t.StartedAt = time.Unix(0, started.Int64)
	}
	if len(payload) > 0 {
		t.Payload = json.RawMessage(payload)
	}
	return t, nil
}

func nullOwner(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UnixNano()
}

func nullBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return []byte(b)
}

func (t *sqliteTx) InsertTask(task Task) (int64, error) {
	res, err := t.tx.Exec(`INSERT INTO tasks (kind, task_queue, tenant, run_id, workflow_id, scheduled_event_id, attempt, visible_at, lease_owner, lease_token, lease_expires_at, payload, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		string(task.Kind), task.TaskQueue, task.Tenant, task.RunID, task.WorkflowID, task.ScheduledEventID, task.Attempt,
		task.VisibleAt.UnixNano(), nullOwner(task.LeaseOwner), task.LeaseToken, nullTime(task.LeaseExpiresAt), nullBytes(task.Payload), task.CreatedAt.UnixNano())
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func (t *sqliteTx) EnsureWorkflowTask(run Run, now time.Time) (int64, bool, error) {
	res, err := t.tx.Exec(`INSERT OR IGNORE INTO tasks (kind, task_queue, tenant, run_id, workflow_id, scheduled_event_id, attempt, visible_at, created_at) VALUES (?,?,?,?,?,?,?,?,?)`,
		string(KindWorkflow), run.TaskQueue, run.Tenant, run.RunID, run.WorkflowID, 0, 1, now.UnixNano(), now.UnixNano())
	if err != nil {
		return 0, false, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return 0, false, nil
	}
	id, err := res.LastInsertId()
	return id, err == nil, err
}

func (t *sqliteTx) GetTask(id int64) (Task, error) {
	return scanTask(t.tx.QueryRow(`SELECT `+taskCols+` FROM tasks WHERE task_id = ?`, id))
}

func (t *sqliteTx) LeaseTask(id int64, owner string, now, leaseUntil time.Time) (*Task, bool, error) {
	task, err := scanTask(t.tx.QueryRow(`SELECT `+taskCols+` FROM tasks WHERE task_id = ?`, id))
	if errors.Is(err, ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if task.Leased() || task.VisibleAt.After(now) {
		return &task, false, nil
	}
	task.LeaseOwner, task.LeaseExpiresAt, task.StartedAt = owner, leaseUntil, now
	task.LeaseToken = t.nextToken(task.LeaseToken)
	res, err := t.tx.Exec(`UPDATE tasks SET lease_owner = ?, lease_token = ?, lease_expires_at = ?, started_at = ? WHERE task_id = ? AND lease_owner IS NULL`,
		owner, task.LeaseToken, leaseUntil.UnixNano(), now.UnixNano(), task.ID)
	if err != nil {
		return nil, false, err
	}
	if err := expectOne(res); err != nil {
		return nil, false, err
	}
	return &task, true, nil
}

func (t *sqliteTx) LeaseNextTask(kind TaskKind, queue, owner string, now, leaseUntil time.Time) (*Task, error) {
	task, err := scanTask(t.tx.QueryRow(`SELECT `+taskCols+` FROM tasks WHERE kind = ? AND task_queue = ? AND lease_owner IS NULL AND visible_at <= ? ORDER BY visible_at, task_id LIMIT 1`,
		string(kind), queue, now.UnixNano()))
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	task.LeaseOwner = owner
	task.LeaseToken = t.nextToken(task.LeaseToken)
	task.LeaseExpiresAt = leaseUntil
	task.StartedAt = now
	res, err := t.tx.Exec(`UPDATE tasks SET lease_owner = ?, lease_token = ?, lease_expires_at = ?, started_at = ? WHERE task_id = ? AND lease_owner IS NULL`,
		owner, task.LeaseToken, leaseUntil.UnixNano(), now.UnixNano(), task.ID)
	if err != nil {
		return nil, err
	}
	if err := expectOne(res); err != nil {
		return nil, err
	}
	return &task, nil
}

func (t *sqliteTx) UpdateTask(task Task) error {
	res, err := t.tx.Exec(`UPDATE tasks SET attempt = ?, visible_at = ?, lease_owner = ?, lease_token = ?, lease_expires_at = ?, started_at = ?, payload = ? WHERE task_id = ?`,
		task.Attempt, task.VisibleAt.UnixNano(), nullOwner(task.LeaseOwner), task.LeaseToken, nullTime(task.LeaseExpiresAt), nullTime(task.StartedAt), nullBytes(task.Payload), task.ID)
	if err != nil {
		return err
	}
	return expectOne(res)
}

func (t *sqliteTx) DeleteTask(id int64) error {
	_, err := t.tx.Exec(`DELETE FROM tasks WHERE task_id = ?`, id)
	return err
}

func (t *sqliteTx) DeleteRun(runID string) error {
	var status string
	if err := t.tx.QueryRow(`SELECT status FROM workflows WHERE run_id = ?`, runID).Scan(&status); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if status == string(api.StatusRunning) {
		return ErrConflict
	}
	for _, q := range []string{`DELETE FROM events WHERE run_id = ?`, `DELETE FROM tasks WHERE run_id = ?`,
		`DELETE FROM timers WHERE run_id = ?`, `DELETE FROM workflows WHERE run_id = ?`} {
		if _, err := t.tx.Exec(q, runID); err != nil {
			return err
		}
	}
	return nil
}

func (t *sqliteTx) DeleteRunTasks(runID string) error {
	_, err := t.tx.Exec(`DELETE FROM tasks WHERE run_id = ?`, runID)
	return err
}

// ListTasks lists tasks, optionally filtered by lease owner and/or run.
func (s *SQLite) ListTasks(ctx context.Context, f TaskFilter) ([]Task, error) {
	q := `SELECT ` + taskCols + ` FROM tasks WHERE 1=1`
	var args []any
	if f.LeaseOwner != "" {
		q += ` AND lease_owner = ?`
		args = append(args, f.LeaseOwner)
	}
	if f.RunID != "" {
		q += ` AND run_id = ?`
		args = append(args, f.RunID)
	}
	if f.Unleased {
		q += ` AND lease_owner IS NULL`
	}
	q += ` ORDER BY task_id`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Task
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, task)
	}
	return out, rows.Err()
}

func (t *sqliteTx) ExpiredLeases(now time.Time, limit int) ([]Task, error) {
	rows, err := t.tx.Query(`SELECT `+taskCols+` FROM tasks WHERE lease_owner IS NOT NULL AND lease_expires_at <= ? ORDER BY lease_expires_at LIMIT ?`, now.UnixNano(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Task
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, task)
	}
	return out, rows.Err()
}

func expectOne(res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrConflict
	}
	return nil
}

// ---- timers ----

func (t *sqliteTx) InsertTimer(tm Timer) error {
	_, err := t.tx.Exec(`INSERT INTO timers (run_id, seq, fire_at) VALUES (?,?,?)`, tm.RunID, tm.Seq, tm.FireAt.UnixNano())
	return err
}

func (t *sqliteTx) DueTimers(now time.Time, limit int) ([]Timer, error) {
	rows, err := t.tx.Query(`SELECT run_id, seq, fire_at FROM timers WHERE fire_at <= ? ORDER BY fire_at LIMIT ?`, now.UnixNano(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTimers(rows)
}

func (t *sqliteTx) DeleteTimer(runID string, seq int64) error {
	_, err := t.tx.Exec(`DELETE FROM timers WHERE run_id = ? AND seq = ?`, runID, seq)
	return err
}

func (t *sqliteTx) DeleteRunTimers(runID string) error {
	_, err := t.tx.Exec(`DELETE FROM timers WHERE run_id = ?`, runID)
	return err
}

func scanTimers(rows *sql.Rows) ([]Timer, error) {
	var out []Timer
	for rows.Next() {
		var tm Timer
		var at int64
		if err := rows.Scan(&tm.RunID, &tm.Seq, &at); err != nil {
			return nil, err
		}
		tm.FireAt = time.Unix(0, at)
		out = append(out, tm)
	}
	return out, rows.Err()
}

func (s *SQLite) NextTimer(ctx context.Context) (time.Time, bool, error) {
	var v sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT MIN(fire_at) FROM timers`).Scan(&v); err != nil || !v.Valid {
		return time.Time{}, false, err
	}
	return time.Unix(0, v.Int64), true, nil
}

func (s *SQLite) ListTimers(ctx context.Context, runID string) ([]Timer, error) {
	q, args := `SELECT run_id, seq, fire_at FROM timers ORDER BY fire_at`, []any{}
	if runID != "" {
		q, args = `SELECT run_id, seq, fire_at FROM timers WHERE run_id = ? ORDER BY fire_at`, []any{runID}
	}
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTimers(rows)
}

func (s *SQLite) CountTimers(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM timers`).Scan(&n)
	return n, err
}

func (t *sqliteTx) EventsOfType(runID string, types []api.EventType) ([]api.Event, error) {
	if len(types) == 0 {
		return nil, nil
	}
	ph := strings.TrimSuffix(strings.Repeat("?,", len(types)), ",")
	args := []any{runID}
	for _, ty := range typeArgs(types) {
		args = append(args, ty)
	}
	rows, err := t.tx.Query(`SELECT payload FROM events WHERE run_id = ? AND type IN (`+ph+`) ORDER BY event_id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []api.Event
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		var ev api.Event
		if err := json.Unmarshal(b, &ev); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

func (t *sqliteTx) PutSchedule(s api.Schedule) error {
	next, body, err := scheduleRow(s)
	if err != nil {
		return err
	}
	_, err = t.tx.Exec(`INSERT INTO schedules (schedule_id, next_fire_at, body) VALUES (?,?,?)
		ON CONFLICT(schedule_id) DO UPDATE SET next_fire_at = excluded.next_fire_at, body = excluded.body`, s.ScheduleID, next, body)
	return err
}

func (t *sqliteTx) GetSchedule(id string) (api.Schedule, error) {
	var body []byte
	if err := t.tx.QueryRow(`SELECT body FROM schedules WHERE schedule_id = ?`, id).Scan(&body); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return api.Schedule{}, ErrNotFound
		}
		return api.Schedule{}, err
	}
	return decodeSchedule(body)
}

func (t *sqliteTx) DeleteSchedule(id string) error {
	res, err := t.tx.Exec(`DELETE FROM schedules WHERE schedule_id = ?`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (t *sqliteTx) DueSchedules(now time.Time, limit int) ([]api.Schedule, error) {
	rows, err := t.tx.Query(`SELECT body FROM schedules WHERE next_fire_at IS NOT NULL AND next_fire_at <= ? ORDER BY next_fire_at LIMIT ?`, now.UnixNano(), limit)
	if err != nil {
		return nil, err
	}
	return scanSchedules(rows)
}

func (s *SQLite) ListSchedules(ctx context.Context) ([]api.Schedule, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT body FROM schedules ORDER BY schedule_id`)
	if err != nil {
		return nil, err
	}
	return scanSchedules(rows)
}

func scanSchedules(rows *sql.Rows) ([]api.Schedule, error) {
	defer rows.Close()
	var out []api.Schedule
	for rows.Next() {
		var body []byte
		if err := rows.Scan(&body); err != nil {
			return nil, err
		}
		s, err := decodeSchedule(body)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
