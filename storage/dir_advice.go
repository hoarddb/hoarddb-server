package storage

import (
	"fmt"
	"path/filepath"
	"sync"
)

// directoryAdvice holds, by directory, the advice a ring node gives for a refusal that names its
// store or its log (DirectoryGoneError, a damaged incarnation file, a hole in the log). What is safe
// depends on whether the node is a cluster member, and storage does not know: a member put on an
// empty directory keeps its id and forgets its Raft term and log. One entry per directory of an open
// ring node, cleared at its close.
var directoryAdvice sync.Map

// SetDirectoryAdvice sets the advice that ends the refusals about dir: a ring node registers its
// store and its log directories at open.
func SetDirectoryAdvice(dir, advice string) {
	directoryAdvice.Store(filepath.Clean(dir), advice)
}

// ClearDirectoryAdvice removes what SetDirectoryAdvice stored for dir.
func ClearDirectoryAdvice(dir string) {
	directoryAdvice.Delete(filepath.Clean(dir))
}

// adviceForDirectory is the node's advice for dir, or fallback, the single node's advice, when none
// is registered. No text of this package tells anyone to empty a directory.
func adviceForDirectory(dir, fallback string) string {
	if registered, ok := directoryAdvice.Load(filepath.Clean(dir)); ok {
		return registered.(string)
	}
	return fallback
}

// keepLogAndRebuildAdvice is the way out of a log in walDir that this node cannot read and
// -repair-log cannot repair, for a caller that does not know what kind of node it is. It never
// offers an older log: under the current store that gives acknowledged sequences again, and no node
// can copy another's log (BUG-1265).
func keepLogAndRebuildAdvice(walDir string) string {
	return fmt.Sprintf("keep %s as it is, and do not put back an older copy of the log: the node would give sequence "+
		"numbers it already acknowledged to new writes. If other members of a cluster hold this node's data, start it "+
		"again on an empty ring directory with the same node id, keys and address, and run 'replace-node <node> --with "+
		"<node>@<addr>' on any member; if none does, start it on an empty data directory and run 'hoarddb restore <dump file>'",
		filepath.Dir(filepath.Clean(walDir)))
}
