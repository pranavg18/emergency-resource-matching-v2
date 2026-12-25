package node

import (
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/store"
)

func openStore(t *testing.T, path string) *store.Store {
	t.Helper()
	s, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func isStale(err error) bool {
	var stale *StaleCoordinator
	return errors.As(err, &stale)
}

func TestTheGateStaysShutAcrossARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), store.FileName)
	nothing := func() error { return nil }
	for _, step := range []struct {
		generation int64
		stale      bool
	}{{0, false}, {5, false}, {5, false}, {4, true}, {0, true}, {7, false}, {5, true}} {
		s := openStore(t, path) // each call finds the node restarted
		saved, err := s.Generation()
		if err != nil {
			t.Fatal(err)
		}
		gate := NewGate(saved, s.SaveGeneration)
		if err := gate.Change(step.generation, nothing); isStale(err) != step.stale || (err != nil) != step.stale {
			t.Errorf("generation %d after %d: %v", step.generation, saved, err)
		}
		s.Close()
	}
}

// The old coordinator's change is running when the new one arrives. The new
// one must wait for it, and nothing the old one sends may start after that.
func TestNoOldChangeLandsOnceANewCoordinatorIsAdmitted(t *testing.T) {
	gate := NewGate(1, func(int64) error { return nil })
	running, finish := make(chan struct{}), make(chan struct{})
	old := make(chan error, 1)
	go func() {
		old <- gate.Change(1, func() error { close(running); <-finish; return nil })
	}()
	<-running
	admitted := make(chan error, 1)
	go func() { admitted <- gate.Admit(2) }()
	select {
	case <-admitted:
		t.Fatal("the new coordinator was admitted in the middle of a change")
	case <-time.After(50 * time.Millisecond):
	}
	close(finish)
	if err := errors.Join(<-old, <-admitted); err != nil {
		t.Fatal(err)
	}
	if err := gate.Change(1, func() error { t.Error("an old change ran"); return nil }); !isStale(err) {
		t.Errorf("the old coordinator got %v", err)
	}
}

// The same, with the two arriving at the same moment in every possible order.
func TestAdmissionAndAnOldChangeNeverOverlap(t *testing.T) {
	for range 5000 {
		gate := NewGate(1, func(int64) error { return nil })
		var admitted atomic.Bool
		var both sync.WaitGroup
		both.Go(func() {
			_ = gate.Change(1, func() error {
				if admitted.Load() {
					t.Error("an old change ran after the new coordinator was admitted")
				}
				return nil
			})
		})
		both.Go(func() { _ = gate.Admit(2); admitted.Store(true) })
		both.Wait()
	}
}

func TestAGenerationThatCannotBeSavedIsNotAdmitted(t *testing.T) {
	full := errors.New("disk full")
	gate := NewGate(1, func(int64) error { return full })
	if err := gate.Admit(2); !errors.Is(err, full) || gate.Current() != 1 {
		t.Errorf("Admit = %v, now at %d", err, gate.Current())
	}
	if err := gate.Change(1, func() error { return nil }); err != nil {
		t.Errorf("the current coordinator got %v", err)
	}
}
