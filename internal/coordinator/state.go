package coordinator

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"

	"github.com/hashicorp/raft"
)

// SavedState is what the coordinators must agree on and never forget. Raft
// keeps a copy of it on every coordinator's disk. Records are not part of it:
// they go from the leading coordinator straight to the storage nodes.
type SavedState struct {
	// Generation is the number of the coordinator that leads now, higher than
	// that of any before it. See node.Gate.
	Generation int64 `json:"generation,omitempty"`
	// InSync is each shard's in-sync set, in shard order.
	InSync [][]string `json:"in_sync"`
	// Stores is the store id each of those nodes had. A state from before store
	// ids has none.
	Stores map[string]string `json:"stores,omitempty"`
	// URLs is where each storage node was reached last, so that a new leader can
	// call them all at once instead of waiting for their heartbeats.
	URLs map[string]string `json:"urls,omitempty"`
	// Writes is how many changes the database of each of those nodes has seen,
	// or somewhat fewer: see writes.go.
	Writes map[string]int64 `json:"writes,omitempty"`
}

func (s SavedState) check(shardCount int) error {
	if len(s.InSync) != shardCount {
		return fmt.Errorf("it lists %d shards, not %d", len(s.InSync), shardCount)
	}
	return nil
}

func (s SavedState) clone() SavedState {
	s.InSync = append([][]string(nil), s.InSync...)
	for i, ids := range s.InSync {
		s.InSync[i] = append([]string{}, ids...)
	}
	s.Stores, s.URLs, s.Writes = maps.Clone(s.Stores), maps.Clone(s.URLs), maps.Clone(s.Writes)
	return s
}

// command is one entry of the Raft log.
type command struct {
	// Lead is a new leader's first entry: it raises the generation, to the
	// leader's clock in milliseconds if that is higher than one more. So the
	// generation also grows if someone deletes the state of all coordinators.
	Lead *leadCommand `json:"lead,omitempty"`
	// Save replaces the state. It counts only while its generation still leads.
	Save *SavedState `json:"save,omitempty"`
}

type leadCommand struct {
	Clock  int64       `json:"clock"`
	Import *SavedState `json:"import,omitempty"` // used only if there is no state yet
}

var errOutdated = errors.New("a newer coordinator leads")

// machine is the state as the Raft log built it. Raft calls its methods one at
// a time, in the same order on every coordinator.
type machine struct{ state SavedState }

// Apply returns the resulting SavedState for Lead, and nil or an error for Save.
func (m *machine) Apply(entry *raft.Log) any {
	var cmd command
	if err := json.Unmarshal(entry.Data, &cmd); err != nil {
		return fmt.Errorf("unreadable log entry %d: %w", entry.Index, err)
	}
	switch {
	case cmd.Lead != nil:
		if m.state.Generation == 0 && cmd.Lead.Import != nil {
			m.state = cmd.Lead.Import.clone()
		}
		m.state.Generation = max(m.state.Generation+1, cmd.Lead.Clock)
		return m.state.clone()
	case cmd.Save != nil:
		// The process that sent this may have lost the lead and won it again
		// since. What it remembers from before must not come back.
		if cmd.Save.Generation != m.state.Generation {
			return errOutdated
		}
		m.state = cmd.Save.clone()
	}
	return nil
}

// Snapshot and Restore let Raft drop old log entries.
func (m *machine) Snapshot() (raft.FSMSnapshot, error) {
	raw, err := json.Marshal(m.state)
	return snapshot(raw), err
}

func (m *machine) Restore(from io.ReadCloser) error {
	defer from.Close()
	m.state = SavedState{}
	return json.NewDecoder(from).Decode(&m.state)
}

type snapshot []byte

func (s snapshot) Persist(to raft.SnapshotSink) error {
	if _, err := to.Write(s); err != nil {
		return errors.Join(err, to.Cancel())
	}
	return to.Close()
}

func (s snapshot) Release() {}

// legacyStateFile is where a coordinator kept its state before there were
// several. A new group starts from it and then renames it.
const legacyStateFile = "in-sync.json"

// loadLegacy returns that state, or nil if there is no such file. A file that
// cannot be read is an error, never "no file": starting without the sets could
// promote a node that lacks acknowledged writes.
func loadLegacy(path string, shardCount int) (*SavedState, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var state SavedState
	if err = json.Unmarshal(raw, &state); err == nil {
		err = state.check(shardCount)
	}
	if err != nil {
		return nil, fmt.Errorf("%s is not valid: %w", path, err)
	}
	return &state, nil
}
