package coordinator

import (
	"io"
	"log/slog"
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
	node, err := r.Register(id, shard, "http://"+id, 0)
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
	if _, err := r.Register("s0-a", 1, "http://x", 0); err == nil {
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
	if !r.MarkInSync("s2-b") {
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
