//go:build !unix

package filelock

import "sync"

// Without flock the lock still serializes every caller in this process;
// cross-process exclusion on non-unix platforms is out of scope for the
// unix-only deployments BadTower targets.
var mu sync.Mutex

func lock(string) (func(), error) {
	mu.Lock()
	return mu.Unlock, nil
}
