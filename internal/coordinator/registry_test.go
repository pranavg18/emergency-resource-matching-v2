package coordinator

import (
	"errors"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newTestRegistry(synced *[]string) *Registry {
	return NewRegistry(3, func(id string) {
		if synced != nil {
			*synced = append(*synced, id)
		}
	}, quiet())
}

func mustRegister(t *testing.T, r *Registry, id string, shard int) NodeInfo {
	t.Helper()
	return mustRegisterStore(t, r, id, shard, "store-of-"+id)
}

func mustRegisterStore(t *testing.T, r *Registry, id string, shard int, storeID string) NodeInfo {
	t.Helper()
	node, err := r.Register(Registration{NodeID: id, Shard: shard, URL: "http://" + id, StoreID: storeID})
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func TestAdmission(t *testing.T) {
	var synced []string
	r := newTestRegistry(&synced)
	if a := mustRegister(t, r, "s0-a", 0); a.State != Up || a.Role != RolePrimary {
		t.Fatalf("first node = %s %s, want UP primary", a.State, a.Role)
	}
	if b := mustRegister(t, r, "s0-b", 0); b.State != Syncing || b.Role != RoleReplica {
		t.Fatalf("second node = %s %s, want SYNCING replica", b.State, b.Role)
	}
	if len(synced) != 1 || synced[0] != "s0-b" {
		t.Fatalf("sync requested for %v", synced)
	}
	if _, err := r.Register(Registration{NodeID: "s0-a", Shard: 1, URL: "http://x"}); err == nil {
		t.Fatal("a node changed shard")
	}
}

func TestTheLastInSyncMemberIsNeverRemoved(t *testing.T) {
	r := newTestRegistry(nil)
	mustRegister(t, r, "s1-a", 1)
	mustRegister(t, r, "s1-b", 1) // SYNCING, so not in sync
	r.MarkDown("s1-a", "test")
	if p := r.Primary(1); p != nil {
		t.Fatalf("a SYNCING node was promoted: %+v", p)
	}
	if view := r.Snapshot()[1]; len(view.InSync) != 1 || view.InSync[0] != "s1-a" {
		t.Fatalf("in sync = %v, want [s1-a]", view.InSync)
	}
	// The same node returns and resumes as primary without a sync.
	node, _ := r.Heartbeat("s1-a")
	if node.State != Up || node.Role != RolePrimary {
		t.Fatalf("returning last member = %s %s", node.State, node.Role)
	}
}

func TestPrimaryFailurePromotesAnInSyncReplica(t *testing.T) {
	r := newTestRegistry(nil)
	mustRegister(t, r, "s2-a", 2)
	mustRegister(t, r, "s2-b", 2)
	if !r.MarkInSync("s2-b", "store-of-s2-b") {
		t.Fatal("MarkInSync failed")
	}
	r.MarkDown("s2-a", "test")
	if p := r.Primary(2); p == nil || p.NodeID != "s2-b" {
		t.Fatalf("primary = %+v, want s2-b", p)
	}
	view := r.Snapshot()[2]
	if len(view.InSync) != 1 || view.InSync[0] != "s2-b" {
		t.Fatalf("in sync = %v, want [s2-b]", view.InSync)
	}
	// The old primary comes back as a replica that must sync first.
	node, _ := r.Heartbeat("s2-a")
	if node.State != Syncing || node.Role != RoleReplica {
		t.Fatalf("returning old primary = %s %s", node.State, node.Role)
	}
	if got := r.Readable(2); len(got) != 1 || got[0].NodeID != "s2-b" {
		t.Fatalf("readable = %+v", got)
	}
}

func TestMarkDownIfStaleSparesANodeThatJustHeartbeat(t *testing.T) {
	r := newTestRegistry(nil)
	clock := time.Now()
	r.now = func() time.Time { return clock }
	mustRegister(t, r, "s0-a", 0)
	clock = clock.Add(7 * time.Second)
	if stale := r.Stale(6 * time.Second); len(stale) != 1 {
		t.Fatalf("stale = %v", stale)
	}
	if _, err := r.Heartbeat("s0-a"); err != nil { // arrives while the caller waits for the shard lock
		t.Fatal(err)
	}
	if r.MarkDownIfStale("s0-a", 6*time.Second) {
		t.Fatal("marked a node DOWN right after its heartbeat")
	}
}

// restarted is a registry as a new leader builds it: no nodes yet, and shard
// 1's in-sync set from the saved state.
func restarted(inSync ...string) *Registry {
	r := newTestRegistry(nil)
	stores := map[string]string{}
	for _, id := range inSync {
		stores[id] = "store-of-" + id
	}
	r.Restore(SavedState{InSync: [][]string{{}, inSync, {}}, Stores: stores}, func(SavedState) error { return nil })
	return r
}

func TestAfterARestartAnOutdatedNodeWaitsForAnInSyncOne(t *testing.T) {
	r := restarted("s1-a") // s1-b missed acknowledged writes before the restart
	if b := mustRegister(t, r, "s1-b", 1); b.State != Syncing || b.Role != RoleReplica {
		t.Fatalf("outdated node = %s %s, want SYNCING replica", b.State, b.Role)
	}
	if p, readable := r.Primary(1), r.Readable(1); p != nil || len(readable) != 0 {
		t.Fatalf("primary = %+v, readable = %+v; want none", p, readable)
	}
	if b, _ := r.Heartbeat("s1-b"); b.State != Syncing {
		t.Fatalf("outdated node after a heartbeat = %s", b.State)
	}
	r.MarkDown("s1-b", "test")
	if b, _ := r.Heartbeat("s1-b"); b.State != Syncing {
		t.Fatalf("outdated node back from DOWN = %s", b.State)
	}
	if a := mustRegister(t, r, "s1-a", 1); a.State != Up || a.Role != RolePrimary {
		t.Fatalf("in-sync node = %s %s, want UP primary", a.State, a.Role)
	}
}

func TestAfterARestartAnyInSyncNodeMayLead(t *testing.T) {
	r := restarted("s1-a", "s1-b")
	if b := mustRegister(t, r, "s1-b", 1); b.State != Up || b.Role != RolePrimary {
		t.Fatalf("first member back = %s %s, want UP primary", b.State, b.Role)
	}
	// s1-b may take writes before s1-a returns, so s1-a must sync.
	if view := r.Snapshot()[1]; len(view.InSync) != 1 || view.InSync[0] != "s1-b" {
		t.Fatalf("in sync = %v, want [s1-b]", view.InSync)
	}
	if a := mustRegister(t, r, "s1-a", 1); a.State != Syncing || a.Role != RoleReplica {
		t.Fatalf("second member back = %s %s, want SYNCING replica", a.State, a.Role)
	}
}

func TestPersistSavesEveryChangeOnceAndRetriesAFailedSave(t *testing.T) {
	r := newTestRegistry(nil)
	got := make([][]string, 3)
	saves, broken := 0, false
	r.Restore(SavedState{}, func(state SavedState) error {
		if broken {
			return errors.New("disk full")
		}
		saves++
		got = state.InSync
		return nil
	})
	check := func(step string, wantSaves int, want ...string) {
		t.Helper()
		for i := 0; i < 2; i++ { // the second call has nothing to do
			if err := r.Persist(); err != nil {
				t.Fatalf("%s: %v", step, err)
			}
		}
		if saves != wantSaves || strings.Join(got[1], " ") != strings.Join(want, " ") {
			t.Fatalf("%s: %d saves, shard 1 = %v; want %d, %v", step, saves, got[1], wantSaves, want)
		}
	}
	check("start", 0)
	mustRegister(t, r, "s1-a", 1)
	check("an empty first node is only provisional", 1)
	if err := r.Acknowledge(1, map[string]bool{"s1-a": true}); err != nil {
		t.Fatal(err)
	}
	check("first acknowledged write", 2, "s1-a")
	mustRegister(t, r, "s1-b", 1)
	check("a SYNCING node is not in the set, but its address is saved", 3, "s1-a")
	r.MarkInSync("s1-b", "store-of-s1-b")
	check("synced", 4, "s1-a", "s1-b")
	r.MarkDown("s1-a", "test")
	broken = true
	if r.Persist() == nil {
		t.Fatal("a failed save was reported as done")
	}
	broken = false
	check("retried", 5, "s1-b")
	if _, err := r.Heartbeat("s1-a"); err != nil {
		t.Fatal(err)
	}
	r.MarkInSync("s1-a", "store-of-s1-a")
	mustRegister(t, r, "s1-a", 1) // it restarted before anyone noticed: it must sync again
	check("restarted while UP", 6, "s1-b")
}

func TestAfterARestartANodeThatLostItsDiskDoesNotLead(t *testing.T) {
	r := restarted("s1-a", "s1-b")
	if a := mustRegisterStore(t, r, "s1-a", 1, "new disk"); a.State != Syncing {
		t.Fatalf("node with a new disk = %s, want SYNCING", a.State)
	}
	if p := r.Primary(1); p != nil {
		t.Fatalf("primary = %+v before the node with the data is back", p)
	}
	if b := mustRegister(t, r, "s1-b", 1); b.State != Up || b.Role != RolePrimary {
		t.Fatalf("node with the data = %s %s, want UP primary", b.State, b.Role)
	}
	if r.MarkInSync("s1-a", "store-of-s1-a") {
		t.Fatal("a sync into the old disk counted for the new one")
	}
	if !r.MarkInSync("s1-a", "new disk") {
		t.Fatal("the new disk did not join the in-sync set after its sync")
	}
}

func TestAShardWhoseOnlyUpToDateDiskIsLostWaits(t *testing.T) {
	r := newTestRegistry(nil)
	mustRegister(t, r, "s1-a", 1)
	mustRegister(t, r, "s1-b", 1) // SYNCING: only s1-a has everything
	if a := mustRegisterStore(t, r, "s1-a", 1, "new disk"); a.State != Syncing {
		t.Fatalf("node with a new disk = %s, want SYNCING", a.State)
	}
	r.MarkDown("s1-a", "test")
	for _, id := range []string{"s1-a", "s1-b"} { // coming back does not change what they hold
		if node, _ := r.Heartbeat(id); node.State != Syncing {
			t.Fatalf("%s = %s, want SYNCING", id, node.State)
		}
	}
	if p := r.Primary(1); p != nil {
		t.Fatalf("primary = %+v, want none", p)
	}
	if a := mustRegister(t, r, "s1-a", 1); a.State != Up || a.Role != RolePrimary { // its old disk is back
		t.Fatalf("node with its old disk = %s %s, want UP primary", a.State, a.Role)
	}
}

func TestStoreIDsAreLearnedAfterAnUpgrade(t *testing.T) {
	r := newTestRegistry(nil)
	var saved SavedState
	r.Restore(SavedState{InSync: [][]string{{}, {"s1-a", "s1-b"}, {}}}, func(state SavedState) error { saved = state; return nil })
	if a := mustRegister(t, r, "s1-a", 1); a.State != Up {
		t.Fatalf("member saved without a store id = %s, want UP", a.State)
	}
	mustRegister(t, r, "s1-b", 1)
	r.MarkInSync("s1-b", "store-of-s1-b")
	if err := r.Persist(); err != nil {
		t.Fatal(err)
	}
	if want := map[string]string{"s1-a": "store-of-s1-a", "s1-b": "store-of-s1-b"}; !reflect.DeepEqual(saved.Stores, want) {
		t.Fatalf("saved stores = %v, want %v", saved.Stores, want)
	}
}

func TestWithNoSavedSetAnEmptyNodeGivesWayToOneThatHasData(t *testing.T) {
	withData := Registration{NodeID: "s1-b", Shard: 1, URL: "http://s1-b", StoreID: "b", MaxVersion: 3}
	r := newTestRegistry(nil)
	mustRegister(t, r, "s1-a", 1) // empty, and first
	if b, _ := r.Register(withData); b.State != Up || b.Role != RolePrimary {
		t.Fatalf("node with data = %s %s, want UP primary", b.State, b.Role)
	}
	if a := r.Node("s1-a"); a.State != Syncing || a.Role != RoleReplica {
		t.Fatalf("empty node = %s %s, want SYNCING replica", a.State, a.Role)
	}
	if view := r.Snapshot()[1]; view.Primary != "s1-b" || len(view.InSync) != 1 || view.InSync[0] != "s1-b" {
		t.Fatalf("shard = %+v, want s1-b alone", view)
	}

	r = newTestRegistry(nil)
	mustRegister(t, r, "s1-a", 1)
	if err := r.Acknowledge(1, map[string]bool{"s1-a": true}); err != nil { // now s1-a has data to protect
		t.Fatal(err)
	}
	if b, _ := r.Register(withData); b.State != Syncing {
		t.Fatalf("node with data after an acknowledged write = %s, want SYNCING", b.State)
	}
}
