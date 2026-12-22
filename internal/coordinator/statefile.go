package coordinator

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// StateFileName is the state file inside DATA_DIR.
const StateFileName = "in-sync.json"

// StateFile keeps each shard's in-sync set across coordinator restarts, as
// readable JSON:
//
//	{"in_sync": [["s0-a", "s0-b"], ["s1-a"], []]}
//
// one list of node ids per shard, in shard order. An empty list means the
// shard has never had a node.
type StateFile struct{ Path string }

type savedState struct {
	InSync [][]string `json:"in_sync"`
}

// Load returns the saved sets, or nil if there is no file yet. A file that
// cannot be read is an error, never "no file": starting without the sets
// could promote a node that lacks acknowledged writes.
func (f StateFile) Load(shardCount int) ([][]string, error) {
	raw, err := os.ReadFile(f.Path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var state savedState
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, fmt.Errorf("%s is not valid: %w", f.Path, err)
	}
	if len(state.InSync) != shardCount {
		return nil, fmt.Errorf("%s is not valid: it lists %d shards, not %d", f.Path, len(state.InSync), shardCount)
	}
	return state.InSync, nil
}

// Save replaces the file and returns once the new one is on disk. A crash at
// any point leaves either the old file or the new one, never a mixture.
func (f StateFile) Save(sets [][]string) error {
	raw, err := json.Marshal(savedState{InSync: sets})
	if err != nil {
		return err
	}
	tmp := f.Path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = file.Write(append(raw, '\n'))
	if err := errors.Join(err, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp, f.Path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(f.Path)) // the rename itself must reach the disk too
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
