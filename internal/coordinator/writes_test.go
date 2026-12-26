package coordinator

import (
	"errors"
	"reflect"
	"testing"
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
