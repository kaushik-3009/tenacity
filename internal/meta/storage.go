// Package meta runs the cluster-metadata service on real nodes: the Raft
// core (internal/raft) driven by wall-clock ticks, an HTTP transport between
// nodes, a durable log on SQLite, and the replicated KV (internal/kv) with
// a client session per process. The deterministic simulator (raftsim,
// kvsim, ownsim) exercises the same raft and kv code; this package is the
// I/O shell around it.
package meta

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"

	"github.com/kaushik-3009/tenacity/internal/raft"
)

// Storage is a durable raft.Storage: log appends and term/vote changes are
// synchronous SQLite transactions (synchronous=FULL), with the log also kept
// in memory for reads. There are no snapshots (ADR-0011).
//
// The commit index is the exception: a change of commit alone is kept in
// memory and written with the next Append (or Close), not in a transaction
// of its own. Raft treats commitIndex as volatile state (Figure 2); a node
// that restarts with an older durable commit replays fewer entries at once
// and learns the rest from the leader's next append or heartbeat. Before
// this, every commit advance on every node cost a synced write, half of
// the metadata group's write load (EVIDENCE E19).
type Storage struct {
	db      *sql.DB
	mem     raft.MemoryStorage
	durable raft.HardState // last hard state written to the database
}

// OpenStorage opens (creating if needed) the Raft log at path.
func OpenStorage(path string) (*Storage, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous(FULL)")
	q.Add("_pragma", "busy_timeout(10000)")
	q.Add("_txlock", "immediate")
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(abs)+"?"+q.Encode())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`
CREATE TABLE IF NOT EXISTS hard_state (id INTEGER PRIMARY KEY CHECK (id = 0), term INTEGER NOT NULL, vote INTEGER NOT NULL, commit_idx INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, noop INTEGER NOT NULL, data BLOB);
CREATE TABLE IF NOT EXISTS snapshot (id INTEGER PRIMARY KEY CHECK (id = 0), idx INTEGER NOT NULL, term INTEGER NOT NULL, data BLOB NOT NULL);`); err != nil {
		db.Close()
		return nil, err
	}
	s := &Storage{db: db}
	var hs raft.HardState
	switch err := db.QueryRow(`SELECT term, vote, commit_idx FROM hard_state WHERE id = 0`).Scan(&hs.Term, &hs.Vote, &hs.Commit); {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		db.Close()
		return nil, err
	}
	s.mem.SetHardState(hs)
	s.durable = hs
	var snap raft.Snapshot
	switch err := db.QueryRow(`SELECT idx, term, data FROM snapshot WHERE id = 0`).Scan(&snap.Index, &snap.Term, &snap.Data); {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		db.Close()
		return nil, err
	default:
		s.mem.InstallSnapshot(snap)
	}
	// Compact and InstallSnapshot delete covered entries in the same
	// transaction that writes the snapshot; the filter is only defensive.
	rows, err := db.Query(`SELECT idx, term, noop, data FROM log WHERE idx > ? ORDER BY idx`, snap.Index)
	if err != nil {
		db.Close()
		return nil, err
	}
	defer rows.Close()
	var es []raft.Entry
	for rows.Next() {
		var e raft.Entry
		var noop bool
		var data []byte
		if err := rows.Scan(&e.Index, &e.Term, &noop, &data); err != nil {
			db.Close()
			return nil, err
		}
		if !noop {
			e.Data = append([]byte{}, data...) // never nil: nil is the no-op marker
		}
		es = append(es, e)
	}
	if err := rows.Err(); err != nil {
		db.Close()
		return nil, err
	}
	s.mem.Append(es)
	return s, nil
}

// Close writes a pending commit index and closes the database.
func (s *Storage) Close() error {
	if hs := s.mem.HardState(); hs != s.durable {
		if _, err := s.db.Exec(upsertHardState, hs.Term, uint64(hs.Vote), hs.Commit); err == nil {
			s.durable = hs
		}
	}
	return s.db.Close()
}

// closeWithoutFlush closes like a crash would leave it (tests only).
func (s *Storage) closeWithoutFlush() error { return s.db.Close() }

const upsertHardState = `INSERT INTO hard_state(id, term, vote, commit_idx) VALUES (0, ?, ?, ?)
	ON CONFLICT(id) DO UPDATE SET term = excluded.term, vote = excluded.vote, commit_idx = excluded.commit_idx`

func (s *Storage) HardState() raft.HardState { return s.mem.HardState() }
func (s *Storage) Snapshot() raft.Snapshot   { return s.mem.Snapshot() }
func (s *Storage) FirstIndex() uint64        { return s.mem.FirstIndex() }
func (s *Storage) LastIndex() uint64         { return s.mem.LastIndex() }

// Compact writes snap and deletes the log it covers, in one transaction.
func (s *Storage) Compact(snap raft.Snapshot) {
	s.writeSnapshot(snap, `DELETE FROM log WHERE idx <= ?`, snap.Index)
	s.mem.Compact(snap)
}

// InstallSnapshot writes snap and deletes the whole log, in one transaction.
func (s *Storage) InstallSnapshot(snap raft.Snapshot) {
	s.writeSnapshot(snap, `DELETE FROM log`)
	s.mem.InstallSnapshot(snap)
}

func (s *Storage) writeSnapshot(snap raft.Snapshot, del string, args ...any) {
	tx, err := s.db.Begin()
	if err != nil {
		panic(fmt.Sprintf("meta: snapshot: %v", err))
	}
	defer tx.Rollback()
	data := snap.Data
	if data == nil {
		data = []byte{}
	}
	if _, err := tx.Exec(`INSERT INTO snapshot(id, idx, term, data) VALUES (0, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET idx = excluded.idx, term = excluded.term, data = excluded.data`, snap.Index, snap.Term, data); err != nil {
		panic(fmt.Sprintf("meta: snapshot: %v", err))
	}
	if _, err := tx.Exec(del, args...); err != nil {
		panic(fmt.Sprintf("meta: snapshot: %v", err))
	}
	if err := tx.Commit(); err != nil {
		panic(fmt.Sprintf("meta: snapshot: %v", err))
	}
}
func (s *Storage) Term(i uint64) uint64 { return s.mem.Term(i) }
func (s *Storage) Entries(lo, hi uint64) []raft.Entry {
	return s.mem.Entries(lo, hi)
}

// SetHardState persists term and vote before returning. A change of commit
// alone is deferred to the next Append or Close (see Storage).
func (s *Storage) SetHardState(h raft.HardState) {
	if h == s.mem.HardState() {
		return
	}
	if h.Term == s.durable.Term && h.Vote == s.durable.Vote {
		s.mem.SetHardState(h)
		return
	}
	if _, err := s.db.Exec(upsertHardState, h.Term, uint64(h.Vote), h.Commit); err != nil {
		// Raft's safety depends on this write; continuing without it could
		// double-vote after a restart. Crash instead.
		panic(fmt.Sprintf("meta: persist hard state: %v", err))
	}
	s.mem.SetHardState(h)
	s.durable = h
}

// Append persists entries, replacing any existing suffix from entries[0].
func (s *Storage) Append(es []raft.Entry) {
	if len(es) == 0 {
		return
	}
	tx, err := s.db.Begin()
	if err != nil {
		panic(fmt.Sprintf("meta: append: %v", err))
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`DELETE FROM log WHERE idx >= ?`, es[0].Index); err != nil {
		panic(fmt.Sprintf("meta: append: %v", err))
	}
	for _, e := range es {
		if _, err := tx.Exec(`INSERT INTO log(idx, term, noop, data) VALUES (?, ?, ?, ?)`, e.Index, e.Term, e.Data == nil, e.Data); err != nil {
			panic(fmt.Sprintf("meta: append: %v", err))
		}
	}
	// Carry a pending commit index in the same transaction (no extra sync).
	hs := s.mem.HardState()
	if hs != s.durable {
		if _, err := tx.Exec(upsertHardState, hs.Term, uint64(hs.Vote), hs.Commit); err != nil {
			panic(fmt.Sprintf("meta: append: %v", err))
		}
	}
	if err := tx.Commit(); err != nil {
		panic(fmt.Sprintf("meta: append: %v", err))
	}
	s.durable = hs
	s.mem.Append(es)
}
