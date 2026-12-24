package wire

import "context"

// AlterSeams are the points of an alter bucket that a test stops at or watches. A server never sets
// them: every member is nil and each call below is one atomic load. They are per node, so a test of a
// ring says which member's alter it means.
type AlterSeams struct {
	// AfterStateWait runs at the declaration's owner once its wait for the cluster's state returned
	// nil and before the rewrite is handed to the write path, so a test can let a bump commit between
	// the owner's wait and its section.
	AfterStateWait func()
	// OnMoved runs at the coordinator each time the owner answered that the declaration moved.
	OnMoved func()
	// BeforeBump runs at the coordinator between the declaration write and its bump, with the
	// statement's context. An error ends the statement there, as a coordinator that died before its
	// bump does: the pending table stays written and no bump is proposed.
	BeforeBump func(ctx context.Context) error
	// OnBump runs after every bump an alter proposed has returned. publishing is true for the bump
	// that only puts another statement's pending table in force; err is what the bump returned.
	OnBump func(publishing bool, err error)
}

// SetAlterSeamsForTest sets the seams of this node's alter bucket; the zero AlterSeams clears them.
// A test seam: a server never calls it.
func (n *Node) SetAlterSeamsForTest(seams AlterSeams) { n.alterer.seams.Store(&seams) }

func (a *AlterBucket) afterStateWait() {
	if seams := a.seams.Load(); seams != nil && seams.AfterStateWait != nil {
		seams.AfterStateWait()
	}
}

func (a *AlterBucket) onMoved() {
	if seams := a.seams.Load(); seams != nil && seams.OnMoved != nil {
		seams.OnMoved()
	}
}

func (a *AlterBucket) beforeBump(ctx context.Context) error {
	if seams := a.seams.Load(); seams != nil && seams.BeforeBump != nil {
		return seams.BeforeBump(ctx)
	}
	return nil
}

func (a *AlterBucket) onBump(publishing bool, err error) {
	if seams := a.seams.Load(); seams != nil && seams.OnBump != nil {
		seams.OnBump(publishing, err)
	}
}
