package store

import (
	"fmt"
	"log/slog"
	"os"
	"time"
)

// WALLockTimeout bounds how long NewPersistentStore waits for another
// process to release the WAL's lock before giving up with an error.
var WALLockTimeout = 2 * time.Minute

// walLockPoll is how often a waiting NewPersistentStore retries the lock.
var walLockPoll = 200 * time.Millisecond

// walLock is an exclusive advisory lock (flock) on path+".lock", held for
// the whole life of a PersistentStore. It is what actually enforces the
// WAL's single-writer invariant, which nothing else in the deployment
// fully guarantees:
//
//   - api.replicaCount=1 and the Deployment's Recreate strategy only cover
//     rollouts. When a pod is deleted or evicted (kubectl delete, a node
//     drain), its ReplicaSet starts the replacement immediately, while the
//     old pod is still draining - observed live on minikube.
//   - ReadWriteOnce is per node, not per pod: both pods on the same node
//     can mount the volume at once.
//
// Without the lock, the replacement replayed the WAL and then compacted it
// (an atomic rename) while the old process was still appending to it. The
// old process's handle then pointed at the unlinked inode, so anything it
// wrote in that window was silently lost. With the lock, the new process
// waits until the old one exits (the kernel releases a flock when its holder
// exits, even on a crash, so a dead process can never wedge it) and only
// then replays - which then includes everything the old process wrote.
//
// flock is per open file description and works across containers on one
// node (same kernel, same inode). On network filesystems its semantics vary,
// and on non-unix platforms it is a no-op (lock_other.go).
type walLock struct{ f *os.File }

func acquireWALLock(path string) (*walLock, error) {
	f, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("store: open wal lock: %w", err)
	}
	deadline := time.Now().Add(WALLockTimeout)
	lastLog := time.Time{}
	for {
		ok, err := tryLock(f)
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("store: lock wal: %w", err)
		}
		if ok {
			return &walLock{f: f}, nil
		}
		if time.Now().After(deadline) {
			_ = f.Close()
			return nil, fmt.Errorf("store: wal %s is still locked by another process after %v", path, WALLockTimeout)
		}
		if time.Since(lastLog) > 5*time.Second {
			slog.Info("waiting for another process to release the wal lock (e.g. the previous api pod still draining)", "wal_path", path)
			lastLog = time.Now()
		}
		time.Sleep(walLockPoll)
	}
}

// release drops the lock (closing the descriptor releases the flock).
func (l *walLock) release() error {
	if l == nil {
		return nil
	}
	return l.f.Close()
}
