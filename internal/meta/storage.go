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

	"tenacity/internal/raft"
)

// Storage is a durable raft.Storage: every write is a synchronous SQLite
// transaction (synchronous=FULL), with the log also kept in memory for
// reads. Metadata traffic is small, and there are no snapshots (ADR-0011).
type Storage struct {
	db  *sql.DB
	mem raft.MemoryStorage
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
CREATE TABLE IF NOT EXISTS log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, noop INTEGER NOT NULL, data BLOB);`); err != nil {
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
	rows, err := db.Query(`SELECT idx, term, noop, data FROM log ORDER BY idx`)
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

// Close the database.
func (s *Storage) Close() error { return s.db.Close() }

func (s *Storage) HardState() raft.HardState { return s.mem.HardState() }
func (s *Storage) LastIndex() uint64         { return s.mem.LastIndex() }
func (s *Storage) Term(i uint64) uint64      { return s.mem.Term(i) }
func (s *Storage) Entries(lo, hi uint64) []raft.Entry {
	return s.mem.Entries(lo, hi)
}

// SetHardState persists term, vote and commit (skipped if unchanged).
func (s *Storage) SetHardState(h raft.HardState) {
	if h == s.mem.HardState() {
		return
	}
	if _, err := s.db.Exec(`INSERT INTO hard_state(id, term, vote, commit_idx) VALUES (0, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET term = excluded.term, vote = excluded.vote, commit_idx = excluded.commit_idx`,
		h.Term, uint64(h.Vote), h.Commit); err != nil {
		// Raft's safety depends on this write; continuing without it could
		// double-vote after a restart. Crash instead.
		panic(fmt.Sprintf("meta: persist hard state: %v", err))
	}
	s.mem.SetHardState(h)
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
	if err := tx.Commit(); err != nil {
		panic(fmt.Sprintf("meta: append: %v", err))
	}
	s.mem.Append(es)
}
