package server

import (
	"github.com/hoarddb/hoarddb-server/ring"
)

// What a bucket's owner knows of its copies, for `show buckets` and
// `describe bucket` (bucket-replication-rev8-spec §12). Everything here is
// read from the owner's memory, the stream states and the awaiting map: no
// request goes to another member, and nothing is kept per bucket.

// replicationView is one bucket's copies as its owner sees them.
type replicationView struct {
	// set is the bucket's replica set, owner first; empty for a node alone.
	set       []ring.Node
	inSync    int
	state     string
	notInSync []string
	pending   []PendingCopy
}

// replicationViewOf is the view of a bucket from this node, which is the
// standalone one: the legacy core has no cluster.
func (s *Server) replicationViewOf(_, _ string) replicationView {
	return replicationView{inSync: 1, state: StateStandalone}
}
