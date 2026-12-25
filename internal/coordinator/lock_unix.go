//go:build unix

package coordinator

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// LockDir makes sure that one coordinator at a time uses dir. Without that, one
// that is being replaced could still save its in-sync sets over those of its
// successor. The lock lasts until the process ends, however it ends.
func LockDir(dir string) error {
	file, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return fmt.Errorf("another coordinator is using %s", dir)
	}
	locked = append(locked, file) // closing the file would release it
	return err
}

var locked []*os.File
