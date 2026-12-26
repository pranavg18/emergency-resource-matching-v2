package coordinator

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

// saving is a registry whose saves are kept in last and counted.
func saving(t *testing.T) (r *Registry, last *SavedState, saves *int) {
	t.Helper()
	last, saves = &SavedState{}, new(int)
	r = newTestRegistry(nil)
	r.Restore(SavedState{InSync: [][]string{{}, {}, {}}}, func(state SavedState) error { *last = state; *saves++; return nil })
	return r, last, saves
}

func mustSaveWrites(t *testing.T, r *Registry) {
	t.Helper()
	if err := r.SaveWrites(); err != nil {
		t.Fatal(err)
	}
}

func TestTheCountsAreSavedOnlyWhenOneHasGrown(t *testing.T) {
	r, last, saves := saving(t)
	mustRegister(t, r, "s1-a", 1)
	if err := r.Acknowledge(1, map[string]bool{"s1-a": true}); err != nil { // now there is something to protect
		t.Fatal(err)
	}
	mustRegister(t, r, "s1-b", 1)
	r.Wrote("s1-a", "store-of-s1-a", 5)
	r.Wrote("s1-b", "store-of-s1-b", 9) // SYNCING, so nobody relies on it yet
	before := *saves
	for range 3 {
		mustSaveWrites(t, r)
	}
	if want := map[string]int64{"s1-a": 5}; *saves != before+1 || !reflect.DeepEqual(last.Writes, want) {
		t.Fatalf("%d saves, %v; want 1 with %v", *saves-before, last.Writes, want)
	}
	r.MarkInSync("s1-b", "store-of-s1-b")
	r.Wrote("s1-a", "store-of-s1-a", 4) // a report that was overtaken by another
	mustSaveWrites(t, r)
	if want := map[string]int64{"s1-a": 5, "s1-b": 9}; *saves != before+2 || !reflect.DeepEqual(last.Writes, want) {
		t.Fatalf("%d saves, %v; want 2 with %v", *saves-before, last.Writes, want)
	}
}

func TestACountBelongsToOneDatabase(t *testing.T) {
	r, last, _ := saving(t)
	mustRegister(t, r, "s1-a", 1)
	mustRegister(t, r, "s1-b", 1)
	r.MarkInSync("s1-b", "store-of-s1-b")
	r.Wrote("s1-a", "store-of-s1-a", 100)
	r.Wrote("s1-a", "another store", 200) // sent before the node lost its disk
	r.Wrote("nobody", "store", 1)
	_ = r.Acknowledge(1, map[string]bool{"s1-a": true, "s1-b": true})
	mustSaveWrites(t, r)
	if last.Writes["s1-a"] != 100 {
		t.Fatalf("saved %v", last.Writes)
	}
	// It comes back with a new disk, syncs, and has counted only that.
	mustRegisterStore(t, r, "s1-a", 1, "new disk")
	r.Wrote("s1-a", "new disk", 3)
	if !r.MarkInSync("s1-a", "new disk") {
		t.Fatal("not in sync")
	}
	if err := r.Persist(); err != nil {
		t.Fatal(err)
	}
	if last.Writes["s1-a"] != 3 || last.Stores["s1-a"] != "new disk" {
		t.Errorf("saved %v for %v", last.Writes, last.Stores)
	}
}

// A node may run a version that does not count for a while. What is known
// about its database stays true.
func TestAKnownCountIsNotForgotten(t *testing.T) {
	r, last := newTestRegistry(nil), SavedState{}
	r.Restore(SavedState{InSync: [][]string{{}, {"s1-a"}, {}}, Stores: map[string]string{"s1-a": "store-of-s1-a"}, Writes: map[string]int64{"s1-a": 50}},
		func(state SavedState) error { last = state; return nil })
	mustRegister(t, r, "s1-a", 1) // reports no count
	if err := r.Persist(); err != nil {
		t.Fatal(err)
	}
	if last.Writes["s1-a"] != 50 {
		t.Errorf("saved %v, want 50", last.Writes)
	}
}

func TestAFailedSaveOfTheCountsIsMadeUpFor(t *testing.T) {
	r, broken, saved := newTestRegistry(nil), true, int64(0)
	r.Restore(SavedState{InSync: [][]string{{}, {"s1-a"}, {}}, Stores: map[string]string{"s1-a": "store-of-s1-a"}}, func(state SavedState) error {
		if broken {
			return errors.New("no majority")
		}
		saved = state.Writes["s1-a"]
		return nil
	})
	mustRegister(t, r, "s1-a", 1)
	r.Wrote("s1-a", "store-of-s1-a", 7)
	if r.SaveWrites() == nil {
		t.Error("a failed save was reported as done")
	}
	broken = false
	mustSaveWrites(t, r)
	if saved != 7 {
		t.Errorf("saved %d, want 7", saved)
	}
}

// The empty node that leads a new shard may still give way to one with data, so
// nothing about it is saved, however often it is asked for.
func TestNothingIsSavedAboutAProvisionalLeader(t *testing.T) {
	r, _, saves := saving(t)
	mustRegister(t, r, "s1-a", 1)
	r.Wrote("s1-a", "store-of-s1-a", 3)
	for range 3 {
		mustSaveWrites(t, r)
	}
	if *saves != 0 {
		t.Errorf("saved %d times", *saves)
	}
}

func TestAnOlderCopyIsNotTaken(t *testing.T) {
	state := SavedState{InSync: [][]string{{}, {"s1-a", "s1-b"}, {}}, Stores: map[string]string{"s1-a": "store-of-s1-a", "s1-b": "store-of-s1-b"},
		Writes: map[string]int64{"s1-a": 50, "s1-b": 60}}
	r := newTestRegistry(nil)
	r.Restore(state, func(SavedState) error { return nil })
	register := func(id, store string, writes int64, counts bool) error {
		_, err := r.Register(Registration{NodeID: id, Shard: 1, URL: "http://" + id, StoreID: store, Writes: writes, Counts: counts})
		return err
	}
	var older *OlderCopy
	if err := register("s1-a", "store-of-s1-a", 49, true); !errors.As(err, &older) || older.Least != 50 {
		t.Fatalf("49 of 50: %v", err)
	}
	if r.Node("s1-a") != nil || r.Primary(1) != nil {
		t.Fatal("it was taken all the same")
	}
	// With an id of its own it is a node that lost its disk: it waits for the other.
	if err := register("s1-a", "renewed", 49, true); err != nil || r.Node("s1-a").State != Syncing || r.Primary(1) != nil {
		t.Fatalf("renewed: %v, %+v", err, r.Node("s1-a"))
	}
	if err := register("s1-b", "store-of-s1-b", 60, true); err != nil || r.Primary(1).NodeID != "s1-b" {
		t.Fatalf("60 of 60: %v", err)
	}
	// While it runs, its own reports count as well.
	r.Wrote("s1-b", "store-of-s1-b", 75)
	if err := register("s1-b", "store-of-s1-b", 70, true); !errors.As(err, &older) || older.Least != 75 {
		t.Errorf("70 of 75: %v", err)
	}
	// A version that does not count cannot be asked.
	if err := register("s1-b", "store-of-s1-b", 0, false); err != nil {
		t.Errorf("without a count: %v", err)
	}
}

// Every call says how far the node's database must have got, and a sync also
// how far that of its source.
func TestCallsNameTheCount(t *testing.T) {
	var header string
	var body map[string]any
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header, body = r.Header.Get(contract.StoreHeader)+" "+r.Header.Get(contract.WritesHeader), nil
		_ = json.NewDecoder(r.Body).Decode(&body)
		_, _ = io.WriteString(w, "{}")
	}))
	defer node.Close()
	r := newTestRegistry(nil)
	for _, id := range []string{"s1-a", "s1-b"} {
		if _, err := r.Register(Registration{NodeID: id, Shard: 1, URL: node.URL, StoreID: "store-of-" + id, Writes: 5, Counts: true}); err != nil {
			t.Fatal(err)
		}
	}
	r.Wrote("s1-a", "store-of-s1-a", 12)
	m := NewSyncManager(r, nil, &Nodes{Client: httpx.NewClient()}, quiet())
	if !m.pass(r.Node("s1-b"), r.Node("s1-a"), false) {
		t.Fatal("the pass failed")
	}
	if header != "store-of-s1-b 5" || body["source_store_id"] != "store-of-s1-a" || body["source_writes"] != 12.0 {
		t.Errorf("header %q, body %v", header, body)
	}
}
