package coordinator

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/hashicorp/raft"
)

func apply(t *testing.T, m *machine, cmd command) any {
	t.Helper()
	raw, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	return m.Apply(&raft.Log{Data: raw})
}

func TestEveryLeaderGetsAHigherGeneration(t *testing.T) {
	m := &machine{}
	var got []int64
	for _, clock := range []int64{1_000, 1_000, 500, 5_000} { // twice the same, then set back
		got = append(got, apply(t, m, command{Lead: &leadCommand{Clock: clock}}).(SavedState).Generation)
	}
	if want := []int64{1_000, 1_001, 1_002, 5_000}; !reflect.DeepEqual(got, want) {
		t.Errorf("generations %v, want %v", got, want)
	}
}

// A coordinator can lose the lead and win it again while a call from before is
// still running. What that call wants to save is outdated.
func TestOnlyTheCurrentGenerationCanSave(t *testing.T) {
	m := &machine{}
	first := apply(t, m, command{Lead: &leadCommand{Clock: 1}}).(SavedState)
	second := apply(t, m, command{Lead: &leadCommand{Clock: 2}}).(SavedState)
	second.InSync = [][]string{{"s0-b"}, {}, {}}
	if err := apply(t, m, command{Save: &second}); err != nil {
		t.Fatal(err)
	}
	first.InSync = [][]string{{"s0-a", "s0-b"}, {}, {}}
	if err, _ := apply(t, m, command{Save: &first}).(error); !errors.Is(err, errOutdated) {
		t.Errorf("an outdated save returned %v", err)
	}
	if !reflect.DeepEqual(m.state, second) {
		t.Errorf("state = %+v", m.state)
	}
}

func TestOldStateIsImportedOnlyIntoANewGroup(t *testing.T) {
	old := &SavedState{Generation: 7, InSync: [][]string{{"s0-a"}, {"s1-a", "s1-b"}, {}}, Stores: map[string]string{"s0-a": "x"}}
	m := &machine{state: SavedState{InSync: make([][]string, 3)}}
	got := apply(t, m, command{Lead: &leadCommand{Clock: 3, Import: old}}).(SavedState)
	if got.Generation != 8 || !reflect.DeepEqual(got.InSync, old.InSync) || got.Stores["s0-a"] != "x" {
		t.Fatalf("imported %+v", got)
	}
	other := &SavedState{Generation: 100, InSync: [][]string{{"s0-b"}, {}, {}}}
	if got := apply(t, m, command{Lead: &leadCommand{Clock: 3, Import: other}}).(SavedState); got.Generation != 9 || got.InSync[0][0] != "s0-a" {
		t.Errorf("a later import changed the state to %+v", got)
	}
}

type sink struct{ bytes.Buffer }

func (*sink) ID() string    { return "" }
func (*sink) Close() error  { return nil }
func (*sink) Cancel() error { return nil }

func TestASnapshotRestoresTheState(t *testing.T) {
	want := SavedState{Generation: 5, InSync: [][]string{{"s0-a"}, {}, {}}, Stores: map[string]string{"s0-a": "x"}, URLs: map[string]string{"s0-a": "http://a"}, Writes: map[string]int64{"s0-a": 12}}
	shot, err := (&machine{state: want}).Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var disk sink
	if err := shot.Persist(&disk); err != nil {
		t.Fatal(err)
	}
	m := &machine{state: SavedState{Generation: 9, Stores: map[string]string{"old": "y"}}}
	if err := m.Restore(io.NopCloser(&disk)); err != nil || !reflect.DeepEqual(m.state, want) {
		t.Errorf("restored %+v, %v", m.state, err)
	}
}

func TestADamagedOldStateIsAnErrorNotAFreshStart(t *testing.T) {
	path := filepath.Join(t.TempDir(), legacyStateFile)
	if state, err := loadLegacy(path, 3); state != nil || err != nil {
		t.Fatalf("no file: got %v, %v", state, err)
	}
	for name, content := range map[string]string{
		"empty": "", "cut short": `{"in_sync":[["s0-a"`, "too few shards": `{"in_sync":[["s0-a"]]}`, "other JSON": `{}`,
	} {
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if state, err := loadLegacy(path, 3); err == nil {
			t.Errorf("%s: loaded %v", name, state)
		}
	}
	if err := os.WriteFile(path, []byte(`{"in_sync":[["s0-a"],[],[]]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if state, err := loadLegacy(path, 3); err != nil || state.Generation != 0 || state.InSync[0][0] != "s0-a" {
		t.Errorf("a file from before generations: %+v, %v", state, err)
	}
}

func TestTheFounderHasTheNewestOldState(t *testing.T) {
	for want, group := range map[string][]Status{
		"a": {{Name: "b", Legacy: -1}, {Name: "a", Legacy: -1}, {Name: "c", Legacy: -1}},
		"b": {{Name: "a", Legacy: -1}, {Name: "b", Legacy: 0}, {Name: "c", Legacy: -1}},
		"c": {{Name: "a", Legacy: 5}, {Name: "b", Legacy: 0}, {Name: "c", Legacy: 6}},
	} {
		if got := founderOf(group); got != want {
			t.Errorf("founder = %s, want %s", got, want)
		}
	}
}

func TestPeers(t *testing.T) {
	env := func(values map[string]string) func(string) string {
		return func(name string) string { return values[name] }
	}
	cfg, err := ConfigFromEnv(env(map[string]string{"DATA_DIR": "/d", "COORDINATOR_NAME": "c-1",
		"COORDINATOR_PEERS": "c-0=host-0:8000:8001, c-1=host-1:8000:8001"}))
	if err != nil || len(cfg.Peers) != 2 || cfg.Self != (Peer{Name: "c-1", HTTP: "host-1:8000", Raft: "host-1:8001"}) {
		t.Errorf("cfg = %+v, %v", cfg, err)
	}
	if cfg, err := ConfigFromEnv(env(map[string]string{"DATA_DIR": "/d"})); err != nil || len(cfg.Peers) != 1 || cfg.Self != alone {
		t.Errorf("on its own: %+v, %v", cfg, err)
	}
	for _, peers := range []string{"c-0", "c-0=host", "c-0=host:1", "c-0=host:1:2,c-0=other:1:2", "c-1=host:1:2", "=h:1:2", "a/b=h:1:2", "c-0=h:1:2,"} {
		if cfg, err := ConfigFromEnv(env(map[string]string{"DATA_DIR": "/d", "COORDINATOR_NAME": "c-0", "COORDINATOR_PEERS": peers})); err == nil {
			t.Errorf("%q accepted as %+v", peers, cfg.Peers)
		}
	}
}
