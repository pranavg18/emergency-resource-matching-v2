package coordinator

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestStateFileRoundTrip(t *testing.T) {
	f := StateFile{Path: filepath.Join(t.TempDir(), StateFileName)}
	if state, err := f.Load(3); state != nil || err != nil {
		t.Fatalf("no file: got %v, %v", state, err)
	}
	for _, want := range []SavedState{
		{InSync: [][]string{{"s0-a", "s0-b"}, {"s1-a"}, {}}, Stores: map[string]string{"s0-a": "x", "s0-b": "y"}},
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
