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

// SavedState is what the coordinator remembers across restarts.
type SavedState struct {
	// Generation of the coordinator that saved this. A file from before
	// generations has none.
	Generation int64 `json:"generation,omitempty"`
	// InSync is each shard's in-sync set, in shard order.
	InSync [][]string `json:"in_sync"`
	// Stores is the store id each of those nodes had. A file from before store
	// ids has none.
	Stores map[string]string `json:"stores,omitempty"`
}

// StateFile keeps a SavedState on disk as readable JSON:
//
//	{"generation":1766683519557,"in_sync":[["s0-a","s0-b"],["s1-a"],[]],
//	 "stores":{"s0-a":"K7…","s0-b":"QX…","s1-a":"3M…"}}
type StateFile struct{ Path string }

// Load returns the saved state, or nil if there is no file yet. A file that
// cannot be read is an error, never "no file": starting without the sets
// could promote a node that lacks acknowledged writes.
func (f StateFile) Load(shardCount int) (*SavedState, error) {
	raw, err := os.ReadFile(f.Path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var state SavedState
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, fmt.Errorf("%s is not valid: %w", f.Path, err)
	}
	if len(state.InSync) != shardCount {
		return nil, fmt.Errorf("%s is not valid: it lists %d shards, not %d", f.Path, len(state.InSync), shardCount)
	}
	return &state, nil
}

// Save replaces the file and returns once the new one is on disk. A crash at
// any point leaves either the old file or the new one, never a mixture.
func (f StateFile) Save(state SavedState) error {
	raw, err := json.Marshal(state)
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
