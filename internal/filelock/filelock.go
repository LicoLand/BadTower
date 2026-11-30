// Package filelock serializes filesystem initialization across processes:
// whoever needs to check-and-create shared on-disk state (a store-root
// marker, a unix listener socket) takes the lock for the whole sequence so
// a concurrent startup can never observe or rewrite half-published state.
// The caller picks the lock path — beside the guarded path when the
// guarded directory must never gain files, or inside it when only the
// guarded filesystem is guaranteed writable.
package filelock

// Lock takes the exclusive lock on path, creating the lock file when the
// parent directory allows it. The returned release unlocks and closes the
// file; the file itself is left in place so waiters never flock a deleted
// inode.
func Lock(path string) (release func(), err error) {
	return lock(path)
}
