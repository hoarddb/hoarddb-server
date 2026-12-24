package storage

// WrapWALRemovalForTest makes every log opened after it route its file removals (op "remove", with the
// file's path) and its directory fsyncs (op "syncDir", with the directory's path) through wrap, which must
// run call exactly once and return its error. It is a test seam for the crash images of the log cut, taken
// between a segment's unlink and the directory fsync that makes it durable (BUG-0829): production code must
// not call it. Call it before the logs it is meant for are opened, and call restore when they are closed.
//
// Nothing enforces the call-once contract: a wrap that skips call drops the removal or the directory fsync
// the log believes it made, and one that calls it twice repeats it, so the log the image is taken of is no
// longer the one a real crash leaves. It writes a package variable without a lock, so no log may be opening
// while it or restore runs.
func WrapWALRemovalForTest(wrap func(op, path string, call func() error) error) (restore func()) {
	previous := walSyscallsAtOpen
	walSyscallsAtOpen = func() walSyscalls {
		sys := previous()
		remove, syncDir := sys.remove, sys.syncDir
		sys.remove = func(path string) error { return wrap("remove", path, func() error { return remove(path) }) }
		sys.syncDir = func(dir string) error { return wrap("syncDir", dir, func() error { return syncDir(dir) }) }
		return sys
	}
	return func() { walSyscallsAtOpen = previous }
}
