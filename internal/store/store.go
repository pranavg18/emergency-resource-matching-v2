// Package store is one storage node's SQLite file: a versioned key-value
// table whose rows are stored and returned exactly as received.
//
// The schema and file location are part of the contract, so a node can open a
// file written by any implementation. The file runs in WAL mode so readers do
// not block the writer. Every read-check-write runs in one transaction opened
// with BEGIN IMMEDIATE, which takes the write lock up front and makes
// compare-and-set atomic across concurrent requests.
package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"math"

	_ "modernc.org/sqlite" // pure Go, so the image needs no C toolchain

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
)

// FileName is the database file inside DATA_DIR.
const FileName = "node.db"

const schema = `
CREATE TABLE IF NOT EXISTS kv (
    key        TEXT    PRIMARY KEY,
    value      TEXT    NOT NULL,
    version    INTEGER NOT NULL,
    deleted    INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    name  TEXT PRIMARY KEY,
    value TEXT NOT NULL
)`

const upsert = `INSERT INTO kv (key, value, version, deleted, updated_at) VALUES (?, ?, ?, ?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value, version = excluded.version,
deleted = excluded.deleted, updated_at = excluded.updated_at`

// Record is one row. A tombstone has Deleted set and an empty Value.
type Record struct {
	Key       string `json:"key"`
	Value     string `json:"value"`
	Version   int64  `json:"version"`
	Deleted   bool   `json:"deleted"`
	UpdatedAt string `json:"updated_at"`
}

// ErrNotFound means the key was never written or holds only a tombstone.
var ErrNotFound = errors.New("not found")

// VersionConflict means if_version did not match the key's current version.
type VersionConflict struct{ Current int64 }

func (e *VersionConflict) Error() string { return fmt.Sprintf("current version is %d", e.Current) }

// DigestEntry is one row's [version, content hash] in a sync digest.
type DigestEntry struct {
	Version int64
	Hash    string
}

// MarshalJSON renders the entry as the contract's two-element array.
func (e DigestEntry) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf("[%d,%q]", e.Version, e.Hash)), nil
}

// Stats are the counts behind GET /internal/stats.
type Stats struct {
	Keys       int64 `json:"keys"`
	Tombstones int64 `json:"tombstones"`
	MaxVersion int64 `json:"max_version"`
}

// Store is safe for concurrent use.
type Store struct {
	db  *sql.DB
	id  string
	now func() string
}

// Open opens (creating if needed) the database file at path.
//
// Pragmas run on every pooled connection: busy_timeout makes a writer wait up
// to 5 s for the lock instead of failing at once. _txlock=immediate makes
// every transaction BEGIN IMMEDIATE.
func Open(path string) (*Store, error) {
	dsn := path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("creating the schema in %s: %w", path, err)
	}
	s := &Store{db: db, now: contract.Now}
	if err := s.loadID(); err != nil {
		db.Close()
		return nil, fmt.Errorf("reading the store id in %s: %w", path, err)
	}
	return s, nil
}

// loadID reads the file's id, and gives it a random one if it has none.
func (s *Store) loadID() error {
	return s.write(func(tx *sql.Tx) error {
		if _, err := tx.Exec("INSERT OR IGNORE INTO meta (name, value) VALUES ('store_id', ?)", rand.Text()); err != nil {
			return err
		}
		return tx.QueryRow("SELECT value FROM meta WHERE name = 'store_id'").Scan(&s.id)
	})
}

// ID identifies this database file: it stays the same for as long as the file
// exists, and a new file gets a new one. A node whose id changed has lost its
// data, whatever it is called.
func (s *Store) ID() string { return s.id }

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// Ping checks that the file is usable.
func (s *Store) Ping(ctx context.Context) error {
	var one int
	return s.db.QueryRowContext(ctx, "SELECT 1").Scan(&one)
}

// write runs fn in one BEGIN IMMEDIATE transaction and commits if it
// returns nil. Database work is not tied to the HTTP request's context: as in
// the Python node, a write the caller stopped waiting for still completes.
func (s *Store) write(fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// versionOf returns the key's current version and deleted flag; (0, false)
// for a key never written.
func versionOf(tx *sql.Tx, key string) (int64, bool, error) {
	var version int64
	var deleted bool
	err := tx.QueryRow("SELECT version, deleted FROM kv WHERE key = ?", key).Scan(&version, &deleted)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return version, deleted, err
}

func nextVersion(current int64) (int64, error) {
	if current == math.MaxInt64 {
		return 0, fmt.Errorf("version %d cannot be incremented", current)
	}
	return current + 1, nil
}

// Get returns the stored row, tombstones included; nil if the key was never
// written.
func (s *Store) Get(key string) (*Record, error) {
	var r Record
	err := s.db.QueryRow("SELECT key, value, version, deleted, updated_at FROM kv WHERE key = ?", key).
		Scan(&r.Key, &r.Value, &r.Version, &r.Deleted, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

// Put writes as primary: the value is stored under the next version. With
// ifVersion, only if the key's current version equals it (0 = never written;
// a tombstone's version counts as current).
func (s *Store) Put(key, value string, ifVersion *int64) (Record, error) {
	var rec Record
	err := s.write(func(tx *sql.Tx) error {
		current, _, err := versionOf(tx, key)
		if err != nil {
			return err
		}
		if ifVersion != nil && *ifVersion != current {
			return &VersionConflict{Current: current}
		}
		version, err := nextVersion(current)
		if err != nil {
			return err
		}
		rec = Record{Key: key, Value: value, Version: version, UpdatedAt: s.now()}
		_, err = tx.Exec(upsert, rec.Key, rec.Value, rec.Version, 0, rec.UpdatedAt)
		return err
	})
	return rec, err
}

// Delete replaces the row with a tombstone under the next version.
func (s *Store) Delete(key string, ifVersion *int64) (Record, error) {
	var rec Record
	err := s.write(func(tx *sql.Tx) error {
		current, deleted, err := versionOf(tx, key)
		if err != nil {
			return err
		}
		if current == 0 || deleted {
			return ErrNotFound
		}
		if ifVersion != nil && *ifVersion != current {
			return &VersionConflict{Current: current}
		}
		version, err := nextVersion(current)
		if err != nil {
			return err
		}
		rec = Record{Key: key, Version: version, Deleted: true, UpdatedAt: s.now()}
		_, err = tx.Exec("UPDATE kv SET value = '', version = ?, deleted = 1, updated_at = ? WHERE key = ?",
			rec.Version, rec.UpdatedAt, key)
		return err
	})
	return rec, err
}

// ApplyReplica stores the primary's row exactly, if it is newer than the one
// held. It never bumps the version. It returns whether it wrote and the
// version now held; receiving a version already held is normal (retries, a
// sync overlapping live writes), not an error.
func (s *Store) ApplyReplica(rec Record) (bool, int64, error) {
	applied, held := false, int64(0)
	err := s.write(func(tx *sql.Tx) error {
		current, _, err := versionOf(tx, rec.Key)
		if err != nil {
			return err
		}
		if rec.Version <= current {
			held = current
			return nil
		}
		applied, held = true, rec.Version
		_, err = tx.Exec(upsert, rec.Key, rec.Value, rec.Version, boolInt(rec.Deleted), rec.UpdatedAt)
		return err
	})
	return applied, held, err
}

// Overwrite makes this node's row exactly rec and reports whether it wrote.
// With allowOlder false (a sync pass while writes still flow) a row older
// than the one held is skipped, since a live replica write may have landed
// after the source was read. With allowOlder true (the final pass, run while
// the shard's writes are paused) the copy is exact whatever was held.
func (s *Store) Overwrite(rec Record, allowOlder bool) (bool, error) {
	wrote := false
	err := s.write(func(tx *sql.Tx) error {
		current, _, err := versionOf(tx, rec.Key)
		if err != nil {
			return err
		}
		if !allowOlder && rec.Version < current {
			return nil
		}
		wrote = true
		_, err = tx.Exec(upsert, rec.Key, rec.Value, rec.Version, boolInt(rec.Deleted), rec.UpdatedAt)
		return err
	})
	return wrote, err
}

// Remove drops a row completely. Only the final sync pass does this, for rows
// the source never had: writes that were never acknowledged.
func (s *Store) Remove(key string) error {
	return s.write(func(tx *sql.Tx) error {
		_, err := tx.Exec("DELETE FROM kv WHERE key = ?", key)
		return err
	})
}

// Digest returns every row, tombstones included, as key -> [version, hash].
func (s *Store) Digest() (map[string]DigestEntry, error) {
	rows, err := s.db.Query("SELECT key, value, version FROM kv")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	entries := map[string]DigestEntry{}
	for rows.Next() {
		var key, value string
		var version int64
		if err := rows.Scan(&key, &value, &version); err != nil {
			return nil, err
		}
		entries[key] = DigestEntry{Version: version, Hash: contract.ContentHash(value)}
	}
	return entries, rows.Err()
}

// Scan returns the live rows whose key starts with prefix, ordered by key. It
// uses a range on the primary key rather than LIKE, which ignores case and
// cannot use the index; the upper bound replaces the prefix's last byte with
// the next one (':' becomes ';').
func (s *Store) Scan(prefix string) ([]Record, error) {
	if !contract.ValidPrefix(prefix) {
		return nil, fmt.Errorf("unsupported prefix %q", prefix)
	}
	upper := prefix[:len(prefix)-1] + string(rune(prefix[len(prefix)-1]+1))
	rows, err := s.db.Query("SELECT key, value, version, deleted, updated_at FROM kv "+
		"WHERE key >= ? AND key < ? AND deleted = 0 ORDER BY key", prefix, upper)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	records := []Record{}
	for rows.Next() {
		var r Record
		if err := rows.Scan(&r.Key, &r.Value, &r.Version, &r.Deleted, &r.UpdatedAt); err != nil {
			return nil, err
		}
		records = append(records, r)
	}
	return records, rows.Err()
}

// Stats counts live rows and tombstones and finds the highest version.
func (s *Store) Stats() (Stats, error) {
	var st Stats
	err := s.db.QueryRow("SELECT COALESCE(SUM(deleted = 0), 0), COALESCE(SUM(deleted = 1), 0), "+
		"COALESCE(MAX(version), 0) FROM kv").Scan(&st.Keys, &st.Tombstones, &st.MaxVersion)
	return st, err
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
