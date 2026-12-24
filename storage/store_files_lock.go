package storage

// LockLogDirectory takes the exclusive, non-blocking flock on a ring log
// directory that a running node holds, so the offline repair can prove the node
// is stopped and a node started during the repair fails its log open. held is
// true when another process holds the lock. The returned release must be called
// after the log is closed. Off Linux the platform lock returns an error instead.
func LockLogDirectory(dir string) (release func(), held bool, err error) {
	return lockDirectory(dir)
}
