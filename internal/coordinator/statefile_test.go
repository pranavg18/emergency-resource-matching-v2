package coordinator

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestStateFileRoundTrip(t *testing.T) {
	f := StateFile{Path: filepath.Join(t.TempDir(), StateFileName)}
	if state, err := f.Load(3); state != nil || err != nil {
		t.Fatalf("no file: got %v, %v", state, err)
	}
	for _, want := range []SavedState{
		{Generation: 7, InSync: [][]string{{"s0-a", "s0-b"}, {"s1-a"}, {}}, Stores: map[string]string{"s0-a": "x", "s0-b": "y"}},
		{InSync: [][]string{{"s0-b"}, {"s1-a", "s1-b"}, {"s2-a"}}}, // as written before store ids existed
	} {
		if err := f.Save(want); err != nil {
			t.Fatal(err)
		}
		if got, err := f.Load(3); err != nil || !reflect.DeepEqual(*got, want) {
			t.Fatalf("got %v, %v; want %v", got, err, want)
		}
	}
}

func TestADamagedStateFileIsAnErrorNotAFreshStart(t *testing.T) {
	for name, content := range map[string]string{
		"empty": "", "cut short": `{"in_sync":[["s0-a"`, "too few shards": `{"in_sync":[["s0-a"]]}`, "other JSON": `{}`,
	} {
		f := StateFile{Path: filepath.Join(t.TempDir(), StateFileName)}
		if err := os.WriteFile(f.Path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if state, err := f.Load(3); err == nil {
			t.Errorf("%s: loaded %v", name, state)
		}
	}
}

func TestAFailedSaveKeepsTheOldFile(t *testing.T) {
	f := StateFile{Path: filepath.Join(t.TempDir(), StateFileName)}
	old := SavedState{InSync: [][]string{{"s0-a"}, {}, {}}}
	if err := f.Save(old); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(f.Path+".tmp", 0o755); err != nil { // the new content cannot be written
		t.Fatal(err)
	}
	if err := f.Save(SavedState{InSync: [][]string{{"s0-b"}, {}, {}}}); err == nil {
		t.Fatal("the save did not fail")
	}
	if got, err := f.Load(3); err != nil || !reflect.DeepEqual(*got, old) {
		t.Fatalf("got %v, %v; want %v", got, err, old)
	}
}

func TestEveryStartGetsAHigherGeneration(t *testing.T) {
	f := StateFile{Path: filepath.Join(t.TempDir(), StateFileName)}
	clock := time.UnixMilli(1_000)
	start := func() int64 {
		t.Helper()
		r := NewRegistry(3, nil, quiet())
		r.now = func() time.Time { return clock }
		state, err := f.Load(3)
		if err != nil {
			t.Fatal(err)
		}
		r.Restore(state, f.Save)
		if err := r.Persist(); err != nil {
			t.Fatal(err)
		}
		return r.Generation()
	}
	got := []int64{start(), start()} // twice in the same millisecond
	clock = time.UnixMilli(500)      // the clock was set back
	got = append(got, start())
	clock = time.UnixMilli(5_000)
	if err := os.Remove(f.Path); err != nil { // someone gave up on the saved state
		t.Fatal(err)
	}
	got = append(got, start())
	if want := []int64{1_000, 1_001, 1_002, 5_000}; !reflect.DeepEqual(got, want) {
		t.Errorf("generations %v, want %v", got, want)
	}
}
