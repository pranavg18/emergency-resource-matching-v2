//go:build !unix

package coordinator

// LockDir does nothing here: the coordinator is deployed on Linux only.
func LockDir(string) error { return nil }
