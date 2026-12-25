package node

import (
	"fmt"
	"sync"
)

// Gate keeps out coordinators that have been replaced. A coordinator can be
// cut off or frozen while another takes over, and not know it when it
// continues: it would then change records behind the new one's back, and both
// could acknowledge a write to the same version.
//
// So every coordinator has a generation, higher than any before it, and sends
// it with each call. The node remembers the highest one it has seen, also
// across restarts, and refuses the others. No generation counts as 0, which is
// accepted until the first real one arrives.
type Gate struct {
	mu      sync.RWMutex
	current int64
	save    func(int64) error
}

// NewGate continues from the generation saved last. save must return only
// once the new one is on disk.
func NewGate(current int64, save func(int64) error) *Gate {
	return &Gate{current: current, save: save}
}

// StaleCoordinator means a newer coordinator than the caller has been here.
type StaleCoordinator struct{ Sent, Current int64 }

func (e *StaleCoordinator) Error() string {
	return fmt.Sprintf("coordinator generation %d has been replaced by %d", e.Sent, e.Current)
}

// Current is the highest generation seen.
func (g *Gate) Current() int64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.current
}

// Admit refuses an older generation and remembers a newer one.
func (g *Gate) Admit(generation int64) error {
	if current := g.Current(); generation == current {
		return nil
	} else if generation < current {
		return &StaleCoordinator{generation, current}
	}
	g.mu.Lock() // waits for the changes that are running
	defer g.mu.Unlock()
	if generation <= g.current { // another call was faster
		if generation < g.current {
			return &StaleCoordinator{generation, g.current}
		}
		return nil
	}
	if err := g.save(generation); err != nil {
		return fmt.Errorf("saving coordinator generation %d: %w", generation, err)
	}
	g.current = generation
	return nil
}

// Change runs one change to the records in the name of a generation. A newer
// one is admitted only between two changes, so once it is, nothing an older
// one sent can land any more, however long it was on its way.
//
// change must be quick and must not wait for the network: it holds up a new
// coordinator, and behind that every other change.
func (g *Gate) Change(generation int64, change func() error) error {
	for {
		g.mu.RLock()
		if generation == g.current {
			defer g.mu.RUnlock()
			return change()
		}
		g.mu.RUnlock()
		if err := g.Admit(generation); err != nil {
			return err
		}
	}
}
