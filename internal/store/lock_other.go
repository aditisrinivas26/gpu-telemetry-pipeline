//go:build !unix

package store

import "os"

// tryLock is a no-op on platforms without flock: single-writer exclusion
// then relies on the deployment alone (api.replicaCount=1, RWO/RWOP PVC).
func tryLock(f *os.File) (bool, error) { return true, nil }
