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
	"strconv"
	"sync"

	_ "modernc.org/sqlite" // pure Go, so the image needs no C toolchain

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
)

// FileName is the database file inside DATA_DIR.
const FileName = "node.db"

// status is a value's top-level "status" if the value is a JSON object that
// holds a string there, and NULL otherwise. json_type fails on text that is not
// JSON, and a failing index expression would refuse the write, hence json_valid.
const status = `CASE WHEN json_valid(value) THEN
    CASE json_type(value, '$.status') WHEN 'text' THEN json_extract(value, '$.status') END END`

// The indexes find the live records of one status without reading the others:
// in key order, and by the time of their last write. SQLite updates them in the
// transaction that writes the row, whichever program writes it, so they cannot
// drift. A file from before they existed gets them when it is opened.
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
);
CREATE INDEX IF NOT EXISTS kv_status_key ON kv (` + status + `, key) WHERE deleted = 0;
CREATE INDEX IF NOT EXISTS kv_status_time ON kv (` + status + `, updated_at) WHERE deleted = 0`

// The live rows of one status, through a named index. Left to choose, SQLite
// sorts every such row by time instead of reading the newest few in order.
const (
	byStatusKey  = " INDEXED BY kv_status_key WHERE deleted = 0 AND " + status + " = ?"
	byStatusTime = " INDEXED BY kv_status_time WHERE deleted = 0 AND " + status + " = ?"
)

const (
	versionQuery = "SELECT version, deleted FROM kv WHERE key = ?"
	countQuery   = `UPDATE meta SET value = CAST(value AS INTEGER) + 1 WHERE name = 'writes'
RETURNING CAST(value AS INTEGER)`
)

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
	now func() string

	mu     sync.Mutex
	id     string
	writes int64

	// Every write runs these. Preparing them once saves about 15% of its time.
	version, upsert, count *sql.Stmt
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
	if err := s.load(); err != nil {
		db.Close()
		return nil, fmt.Errorf("reading the store id in %s: %w", path, err)
	}
	if err := s.prepare(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) prepare() (err error) {
	for query, statement := range map[string]**sql.Stmt{versionQuery: &s.version, upsert: &s.upsert, countQuery: &s.count} {
		if *statement, err = s.db.Prepare(query); err != nil {
			return fmt.Errorf("preparing %q: %w", query, err)
		}
	}
	return nil
}

// load reads the file's id and its count of writes. A new file gets a random id.
func (s *Store) load() error {
	return s.write(func(tx *sql.Tx) error {
		if _, err := tx.Exec("INSERT OR IGNORE INTO meta (name, value) VALUES ('store_id', ?), ('writes', '0')", rand.Text()); err != nil {
			return err
		}
		if err := tx.QueryRow("SELECT value FROM meta WHERE name = 'store_id'").Scan(&s.id); err != nil {
			return err
		}
		return tx.QueryRow("SELECT CAST(value AS INTEGER) FROM meta WHERE name = 'writes'").Scan(&s.writes)
	})
}

// ID identifies this database file: it stays the same for as long as the file
// exists, and a new file gets a new one. A node whose id changed has lost its
// data, whatever it is called.
func (s *Store) ID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.id
}

// Writes is how many changes of records this file has seen. Each is counted in
// the transaction that makes it, so an older copy of the file, such as a
// backup, has a lower number.
func (s *Store) Writes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

// Renew gives the file another id if it still has the id old. It is for a copy
// that lacks changes the database with that id has seen: it is not that
// database, whatever it says.
func (s *Store) Renew(old string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.id != old {
		return nil // another call was faster
	}
	id := rand.Text()
	err := s.write(func(tx *sql.Tx) error {
		_, err := tx.Exec("UPDATE meta SET value = ? WHERE name = 'store_id'", id)
		return err
	})
	if err == nil {
		s.id = id
	}
	return err
}

// Generation is the coordinator generation saved last, 0 if none.
func (s *Store) Generation() (int64, error) {
	var generation int64
	err := s.db.QueryRow("SELECT CAST(value AS INTEGER) FROM meta WHERE name = 'generation'").Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return generation, err
}

// SaveGeneration remembers a coordinator generation.
func (s *Store) SaveGeneration(generation int64) error {
	return s.write(func(tx *sql.Tx) error {
		_, err := tx.Exec("INSERT INTO meta (name, value) VALUES ('generation', ?) "+
			"ON CONFLICT(name) DO UPDATE SET value = excluded.value", strconv.FormatInt(generation, 10))
		return err
	})
}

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

// change is write for a change of records. fn returns whether it made one; if
// so, it is counted.
func (s *Store) change(fn func(tx *sql.Tx) (bool, error)) error {
	var count int64
	err := s.write(func(tx *sql.Tx) error {
		changed, err := fn(tx)
		if err != nil || !changed {
			return err
		}
		return tx.Stmt(s.count).QueryRow().Scan(&count)
	})
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes = max(s.writes, count) // a later one may be here already
	return nil
}

// versionOf returns the key's current version and deleted flag; (0, false)
// for a key never written.
func (s *Store) versionOf(tx *sql.Tx, key string) (int64, bool, error) {
	var version int64
	var deleted bool
	err := tx.Stmt(s.version).QueryRow(key).Scan(&version, &deleted)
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
	err := s.change(func(tx *sql.Tx) (bool, error) {
		current, _, err := s.versionOf(tx, key)
		if err != nil {
			return false, err
		}
		if ifVersion != nil && *ifVersion != current {
			return false, &VersionConflict{Current: current}
		}
		version, err := nextVersion(current)
		if err != nil {
			return false, err
		}
		rec = Record{Key: key, Value: value, Version: version, UpdatedAt: s.now()}
		_, err = tx.Stmt(s.upsert).Exec(rec.Key, rec.Value, rec.Version, 0, rec.UpdatedAt)
		return true, err
	})
	return rec, err
}

// Delete replaces the row with a tombstone under the next version.
func (s *Store) Delete(key string, ifVersion *int64) (Record, error) {
	var rec Record
	err := s.change(func(tx *sql.Tx) (bool, error) {
		current, deleted, err := s.versionOf(tx, key)
		if err != nil {
			return false, err
		}
		if current == 0 || deleted {
			return false, ErrNotFound
		}
		if ifVersion != nil && *ifVersion != current {
			return false, &VersionConflict{Current: current}
		}
		version, err := nextVersion(current)
		if err != nil {
			return false, err
		}
		rec = Record{Key: key, Version: version, Deleted: true, UpdatedAt: s.now()}
		_, err = tx.Exec("UPDATE kv SET value = '', version = ?, deleted = 1, updated_at = ? WHERE key = ?",
			rec.Version, rec.UpdatedAt, key)
		return true, err
	})
	return rec, err
}

// ApplyReplica stores the primary's row exactly, if it is newer than the one
// held. It never bumps the version. It returns whether it wrote and the
// version now held; receiving a version already held is normal (retries, a
// sync overlapping live writes), not an error.
func (s *Store) ApplyReplica(rec Record) (bool, int64, error) {
	applied, held := false, int64(0)
	err := s.change(func(tx *sql.Tx) (bool, error) {
		current, _, err := s.versionOf(tx, rec.Key)
		if err != nil {
			return false, err
		}
		if rec.Version <= current {
			held = current
			return false, nil
		}
		applied, held = true, rec.Version
		_, err = tx.Stmt(s.upsert).Exec(rec.Key, rec.Value, rec.Version, boolInt(rec.Deleted), rec.UpdatedAt)
		return true, err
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
	err := s.change(func(tx *sql.Tx) (bool, error) {
		current, _, err := s.versionOf(tx, rec.Key)
		if err != nil {
			return false, err
		}
		if !allowOlder && rec.Version < current {
			return false, nil
		}
		wrote = true
		_, err = tx.Stmt(s.upsert).Exec(rec.Key, rec.Value, rec.Version, boolInt(rec.Deleted), rec.UpdatedAt)
		return true, err
	})
	return wrote, err
}

// Remove drops a row completely. Only the final sync pass does this, for rows
// the source never had: writes that were never acknowledged.
func (s *Store) Remove(key string) error {
	return s.change(func(tx *sql.Tx) (bool, error) {
		_, err := tx.Exec("DELETE FROM kv WHERE key = ?", key)
		return true, err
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

// maxPageBytes ends a page early when its values are large, so that the reply
// stays well below httpx.MaxBodyBytes and quick to send.
const maxPageBytes = 8 << 20

const columns = "SELECT key, value, version, deleted, updated_at FROM kv"

// keyRange returns the bounds of the keys that start with prefix. A range on
// the key, unlike LIKE, respects case and can use an index; the upper bound
// replaces the prefix's last byte with the next one (':' becomes ';').
func keyRange(prefix string) (string, string, error) {
	if !contract.ValidPrefix(prefix) {
		return "", "", fmt.Errorf("unsupported prefix %q", prefix)
	}
	return prefix, prefix[:len(prefix)-1] + string(rune(prefix[len(prefix)-1]+1)), nil
}

// Scan returns the live rows whose key starts with prefix and comes after the
// key after ("" for the start), in key order. A withStatus other than "" keeps
// only the rows with that status.
//
// With a limit above 0 it returns one page: at most limit rows, and fewer if
// their values are large. next is then the key to continue after, or "" if
// there is nothing more.
func (s *Store) Scan(prefix, withStatus, after string, limit int) (records []Record, next string, err error) {
	low, high, err := keyRange(prefix)
	if err != nil {
		return nil, "", err
	}
	query, args := columns, []any{}
	if withStatus != "" {
		query, args = query+byStatusKey, append(args, withStatus)
	} else {
		query += " WHERE deleted = 0"
	}
	query, args = query+" AND key > ? AND key < ? ORDER BY key", append(args, max(low, after), high)
	if limit > 0 {
		query, args = query+" LIMIT ?", append(args, limit)
	}
	records, full, err := s.list(query, limit > 0, args...)
	if err != nil {
		return nil, "", err
	}
	if full || (limit > 0 && len(records) == limit) {
		next = records[len(records)-1].Key
	}
	return records, next, nil
}

// Newest returns the n live rows under prefix with that status that were
// written last, latest first, or fewer if their values are large. total counts
// all the rows with that status.
func (s *Store) Newest(prefix, withStatus string, n int) (records []Record, total int64, err error) {
	low, high, err := keyRange(prefix)
	if err != nil {
		return nil, 0, err
	}
	err = s.db.QueryRow("SELECT COUNT(*) FROM kv"+byStatusKey+" AND key > ? AND key < ?", withStatus, low, high).Scan(&total)
	if err != nil {
		return nil, 0, err
	}
	records, _, err = s.list(columns+byStatusTime+" AND key > ? AND key < ? ORDER BY updated_at DESC LIMIT ?",
		true, withStatus, low, high, n)
	return records, total, err
}

// list runs a query for columns. A paged one stops once the values add up to
// maxPageBytes, which full reports.
func (s *Store) list(query string, paged bool, args ...any) (records []Record, full bool, err error) {
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	records = []Record{}
	size := 0
	for !full && rows.Next() {
		var r Record
		if err := rows.Scan(&r.Key, &r.Value, &r.Version, &r.Deleted, &r.UpdatedAt); err != nil {
			return nil, false, err
		}
		records, size = append(records, r), size+len(r.Value)
		full = paged && size >= maxPageBytes
	}
	return records, full, rows.Err()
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
