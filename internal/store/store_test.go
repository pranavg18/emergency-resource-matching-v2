package store

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/scan"
)

const key = "request:11111111-1111-4111-8111-111111111111"

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), FileName))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestValuesRoundTripByteForByte(t *testing.T) {
	s := open(t)
	for _, value := range []string{"a\x00b", `{"emoji":"🌊"}`, " <&>"} {
		if _, err := s.Put(key, value, nil); err != nil {
			t.Fatal(err)
		}
		got, err := s.Get(key)
		if err != nil || got.Value != value {
			t.Fatalf("Get = %q, %v; want %q", got.Value, err, value)
		}
	}
}

func TestConditionalWritesHaveOneWinner(t *testing.T) {
	s := open(t)
	zero := int64(0)
	var wins, conflicts int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.Put(key, "{}", &zero)
			mu.Lock()
			defer mu.Unlock()
			var conflict *VersionConflict
			switch {
			case err == nil:
				wins++
			case errors.As(err, &conflict):
				conflicts++
			default:
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if wins != 1 || conflicts != 19 {
		t.Fatalf("wins=%d conflicts=%d", wins, conflicts)
	}
}

func TestDeleteLeavesATombstoneInTheDigest(t *testing.T) {
	s := open(t)
	if _, err := s.Put(key, "{}", nil); err != nil {
		t.Fatal(err)
	}
	rec, err := s.Delete(key, nil)
	if err != nil || rec.Version != 2 || !rec.Deleted {
		t.Fatalf("Delete = %+v, %v", rec, err)
	}
	if _, err := s.Delete(key, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second Delete = %v", err)
	}
	digest, _ := s.Digest()
	want := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if digest[key] != (DigestEntry{2, want}) {
		t.Fatalf("digest = %+v", digest[key])
	}
	if records, _, _ := s.Scan("request:", "", "", 0); len(records) != 0 {
		t.Fatalf("scan returned a tombstone: %+v", records)
	}
}

func TestAnIDBelongsToOneDatabaseFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), FileName)
	id := func(path string) string {
		t.Helper()
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		return s.ID()
	}
	first := id(path)
	if first == "" || id(path) != first {
		t.Fatalf("id = %q, then %q after reopening", first, id(path))
	}
	if other := id(filepath.Join(t.TempDir(), FileName)); other == first {
		t.Fatalf("two files share the id %q", first)
	}
}

// Files written before ids existed have only the kv table.
func TestAFileWithoutAnIDGetsOneAndKeepsItsRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), FileName)
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(key, "{}", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("DROP TABLE meta"); err != nil {
		t.Fatal(err)
	}
	s.Close()

	if s, err = Open(path); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if rec, err := s.Get(key); err != nil || rec == nil || rec.Value != "{}" || s.ID() == "" {
		t.Fatalf("row = %+v, %v; id = %q", rec, err, s.ID())
	}
}

// Exactly the changes of records are counted, in every way there is to make one.
func TestEveryChangeIsCounted(t *testing.T) {
	s := open(t)
	one := int64(1)
	row := func(version int64) Record {
		return Record{Key: keyOf(2), Value: "{}", Version: version, UpdatedAt: "2026-01-01T00:00:00.000Z"}
	}
	for _, step := range []struct {
		name   string
		do     func() error
		counts int64
	}{
		{"put", func() error { _, err := s.Put(key, "{}", nil); return err }, 1},
		{"put at the right version", func() error { _, err := s.Put(key, "{}", &one); return err }, 1},
		{"put at the wrong version", func() error { _, err := s.Put(key, "{}", &one); return err }, 0},
		{"delete", func() error { _, err := s.Delete(key, nil); return err }, 1},
		{"delete again", func() error { _, err := s.Delete(key, nil); return err }, 0},
		{"replica", func() error { _, _, err := s.ApplyReplica(row(3)); return err }, 1},
		{"replica, held already", func() error { _, _, err := s.ApplyReplica(row(3)); return err }, 0},
		{"sync, older and skipped", func() error { _, err := s.Overwrite(row(2), false); return err }, 0},
		{"sync, older and exact", func() error { _, err := s.Overwrite(row(2), true); return err }, 1},
		{"remove", func() error { return s.Remove(keyOf(2)) }, 1},
		{"generation", func() error { return s.SaveGeneration(7) }, 0},
	} {
		before := s.Writes()
		_ = step.do() // some are refused on purpose
		if got := s.Writes() - before; got != step.counts {
			t.Errorf("%s counted as %d, want %d", step.name, got, step.counts)
		}
	}
}

// What a node says about itself after a restart, and what a backup says.
func TestAnOlderCopyHasCountedLess(t *testing.T) {
	path, backup := filepath.Join(t.TempDir(), FileName), filepath.Join(t.TempDir(), FileName)
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() { _, _ = s.Put(keyOf(i), "{}", nil) })
	}
	wg.Wait()
	if _, err := s.db.Exec("VACUUM INTO ?", backup); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(key, "{}", nil); err != nil {
		t.Fatal(err)
	}
	id := s.ID()
	s.Close()
	for file, want := range map[string]int64{path: 21, backup: 20} {
		again, err := Open(file)
		if err != nil {
			t.Fatal(err)
		}
		if again.Writes() != want || again.ID() != id {
			t.Errorf("%s: %d writes, id %q; want %d, %q", file, again.Writes(), again.ID(), want, id)
		}
		again.Close()
	}
}

func TestRenewGivesOneNewID(t *testing.T) {
	path := filepath.Join(t.TempDir(), FileName)
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(key, "{}", nil); err != nil {
		t.Fatal(err)
	}
	old := s.ID()
	var wg sync.WaitGroup
	for range 10 { // several calls find out at once
		wg.Go(func() {
			if err := s.Renew(old); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	renewed := s.ID()
	if err := s.Renew(old); err != nil || renewed == old || s.ID() != renewed {
		t.Errorf("id %q, then %q, then %q (%v)", old, renewed, s.ID(), err)
	}
	s.Close()
	if s, err = Open(path); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.ID() != renewed || s.Writes() != 1 {
		t.Errorf("after a restart: id %q, %d writes", s.ID(), s.Writes())
	}
}

func keyOf(i int) string { return fmt.Sprintf("request:00000000-0000-4000-8000-%012d", i) }

func found(t *testing.T, s *Store, status string) []string {
	t.Helper()
	records, _, err := s.Scan("request:", status, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{}
	for _, r := range records {
		keys = append(keys, r.Key)
	}
	return keys
}

// Any text can be stored, and SQLite must find every record that the filter,
// which checks the results again, would keep. It also finds valid JSON followed
// by a NUL, which the filter drops.
func TestALookupAgreesWithTheFilter(t *testing.T) {
	s := open(t)
	pending := scan.Query{Status: "PENDING"}
	want := []string{}
	for i, value := range []string{
		`{"status":"PENDING"}`,
		` { "a" : [1, {"status":"X"}], "status" : "PENDING" } `,
		`{"st\u0061tus":"PEND\u0049NG"}`,
		`{"status":"PENDING","note":"🌊\ud83c\udf0a"}`,
		`{"status":"PENDING","n":` + strings.Repeat("[", 900) + strings.Repeat("]", 900) + `}`,
		`{"STATUS":"PENDING"}`, `{"status":"pending"}`, `{"status":"PENDING "}`, `{"status":"PENDING\u0000"}`,
		`{"status":["PENDING"]}`, `{"status":{"status":"PENDING"}}`, `{"a":{"status":"PENDING"}}`,
		`{"status":null}`, `{"status":1}`, `{"status":true}`, `{"status":""}`, `{}`,
		`"PENDING"`, `["status","PENDING"]`, `null`, `7`, `status`, `PENDING`, ` `, "\x00",
		`{"status":"PENDING"`, `{"status":"PENDING"}}`, `{"status":"PENDING"} x`, `{'status':'PENDING'}`, `{status:"PENDING"}`,
		`{"status":"PENDING",}`, `{"status":"PENDING","n":NaN}`, `{"status":"PENDING","n":01}`, `{"status":"PENDING"/**/}`,
		"{\"status\":\"PENDING\",\"n\":\"\n\"}", "{\"status\":\"PENDING\"}\x00", "\ufeff{\"status\":\"PENDING\"}",
		strings.Repeat("[", 5000), strings.Repeat("[", 5000) + strings.Repeat("]", 5000),
	} {
		if _, err := s.Put(keyOf(i), value, nil); err != nil {
			t.Fatalf("Put(%.60q) = %v", value, err)
		}
		if pending.Matches(value) {
			want = append(want, keyOf(i))
		}
		got, err := s.Get(keyOf(i))
		if err != nil || got.Value != value {
			t.Fatalf("Get = %.60q, %v; want %.60q", got.Value, err, value)
		}
	}
	records, _, err := s.Scan("request:", "PENDING", "", 0)
	if err != nil || len(want) != 5 {
		t.Fatalf("%v; the filter keeps %v", err, want)
	}
	got := []string{}
	for _, r := range records {
		if pending.Matches(r.Value) {
			got = append(got, r.Key)
		} else if !strings.HasSuffix(r.Value, "\x00") {
			t.Errorf("found %q", r.Value)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("found %v, want %v", got, want)
	}
}

func TestLookupsFollowEveryKindOfWrite(t *testing.T) {
	s := open(t)
	value := func(status string) string { return `{"status":"` + status + `"}` }
	row := func(version int64, status string, deleted bool) Record {
		r := Record{Key: key, Version: version, Deleted: deleted, UpdatedAt: "2026-01-01T00:00:00.000Z"}
		if !deleted {
			r.Value = value(status)
		}
		return r
	}
	for _, step := range []struct {
		name  string
		write func() error
		now   string
	}{
		{"put", func() error { _, err := s.Put(key, value("A"), nil); return err }, "A"},
		{"put again", func() error { _, err := s.Put(key, value("B"), nil); return err }, "B"},
		{"delete", func() error { _, err := s.Delete(key, nil); return err }, ""},
		{"replica", func() error { _, _, err := s.ApplyReplica(row(9, "C", false)); return err }, "C"},
		{"replica tombstone", func() error { _, _, err := s.ApplyReplica(row(10, "", true)); return err }, ""},
		{"sync", func() error { _, err := s.Overwrite(row(3, "D", false), true); return err }, "D"},
		{"remove", func() error { return s.Remove(key) }, ""},
	} {
		if err := step.write(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		for _, status := range []string{"A", "B", "C", "D"} {
			got := found(t, s, status)
			newest, total, err := s.Newest("request:", status, 5)
			if want := status == step.now; err != nil || (len(got) == 1) != want || (len(newest) == 1) != want || (total == 1) != want {
				t.Errorf("after %s, %s: scan %v, newest %v of %d, %v", step.name, status, got, newest, total, err)
			}
		}
	}
}

func TestPagesCoverEveryRecordOnce(t *testing.T) {
	s := open(t)
	statuses := []string{"A", "A", "B"}
	for i := range 40 {
		value := `{"status":"` + statuses[i%3] + `"}`
		if i%10 == 0 {
			value += strings.Repeat(" ", maxPageBytes) // ends its page
		}
		if _, err := s.Put(keyOf(i), value, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Put("resource:00000000-0000-4000-8000-000000000000", `{"status":"A"}`, nil); err != nil {
		t.Fatal(err)
	}
	for _, status := range []string{"", "A", "B", "none"} {
		want := found(t, s, status)
		for _, limit := range []int{1, 7, 40, 100} {
			got, after, pages := []string{}, "", 0
			for {
				records, next, err := s.Scan("request:", status, after, limit)
				if err != nil || len(records) > limit {
					t.Fatalf("page of %d, %v", len(records), err)
				}
				for _, r := range records {
					got = append(got, r.Key)
				}
				if pages++; next == "" {
					break
				}
				after = next
			}
			if !slices.Equal(got, want) {
				t.Errorf("status %q in pages of %d: %v, want %v", status, limit, got, want)
			}
			if status == "" && limit == 100 && pages != 5 {
				t.Errorf("%d pages, want one ended by each of the 4 large values and the rest", pages)
			}
		}
	}
}

func TestNewestIsByTheTimeOfTheLastWrite(t *testing.T) {
	s := open(t)
	for i, at := range []int{3, 1, 4, 0, 2} {
		s.now = func() string { return fmt.Sprintf("2026-01-01T00:00:0%d.000Z", at) }
		if _, err := s.Put(keyOf(i), `{"status":"DONE"}`, nil); err != nil {
			t.Fatal(err)
		}
	}
	records, total, err := s.Newest("request:", "DONE", 3)
	if err != nil || total != 5 || len(records) != 3 ||
		records[0].Key != keyOf(2) || records[1].Key != keyOf(0) || records[2].Key != keyOf(4) {
		t.Errorf("Newest = %+v of %d, %v", records, total, err)
	}
}

// Without the right index these still give the right answer, only slowly.
func TestLookupsReadOnlyWhatTheyReturn(t *testing.T) {
	s := open(t)
	for _, query := range []string{
		columns + byStatusKey + " AND key > ? AND key < ? ORDER BY key LIMIT ?",
		columns + byStatusTime + " AND key > ? AND key < ? ORDER BY updated_at DESC LIMIT ?",
	} {
		rows, err := s.db.Query("EXPLAIN QUERY PLAN "+query, "A", "request:", "request;", 5)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var id, parent, unused int
			var step string
			if err := rows.Scan(&id, &parent, &unused, &step); err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(step, "SEARCH kv USING INDEX kv_status_") {
				t.Errorf("%s\n%s", query, step)
			}
		}
	}
}

func TestAFileFromBeforeTheIndexesGetsThem(t *testing.T) {
	path := filepath.Join(t.TempDir(), FileName)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		"CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL, version INTEGER NOT NULL, " +
			"deleted INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL)",
		"INSERT INTO kv VALUES ('" + keyOf(1) + "', '{\"status\":\"A\"}', 1, 0, ''), ('" + keyOf(2) + "', 'not JSON', 1, 0, '')",
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := found(t, s, "A"); !slices.Equal(got, []string{keyOf(1)}) {
		t.Errorf("found %v", got)
	}
}
