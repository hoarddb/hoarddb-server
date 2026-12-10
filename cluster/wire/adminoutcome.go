package wire

import (
	"errors"
	"slices"
)

// stepGuard keeps a multi-step admin command honest about what it may claim. A create, an alter and a drop
// are several writes (a reverse-index document, a declaration, a schema bump), and write_outcome describes
// one attempt of the request: once any step has committed, the command has changed something, so no later
// refusal may say not_applied, whatever the step that failed knew about itself. The guard counts the steps
// that committed; bound is applied to every error a run returns.
type stepGuard struct{ committed int }

// committedStep records that a step of the command took effect.
func (g *stepGuard) committedStep() { g.committed++ }

// finalApplied marks the error of a command's last step that answered applied. Only the last step may: an
// earlier committed step leaves the command unfinished, so it says unknown, but when the last step took its
// position the command is done and the apply that failed afterwards is the command's own.
type finalApplied struct{ err error }

func (e *finalApplied) Error() string { return e.err.Error() }
func (e *finalApplied) Unwrap() error { return e.err }

// lastStep is err as the final write of a command answers it: left alone by bound when it says applied.
func (g *stepGuard) lastStep(err error) error {
	if word, tagged := outcomeOf(err); tagged && word == WriteApplied {
		return &finalApplied{err: err}
	}
	return err
}

// bound is err as the command may answer it: untouched while no step has committed, unknown afterwards. The
// tree rule (the least certain word wins) makes the outer unknown stand over a not_applied or applied tag
// the failing step left inside. The text is not changed.
func (g *stepGuard) bound(err error) error {
	if err == nil || g.committed == 0 {
		return err
	}
	var last *finalApplied
	if errors.As(err, &last) {
		return err
	}
	return unknownOutcome(err)
}

// adminStateChanging lists the RING_ADMIN verbs that change state, so their UNAVAILABLE may carry
// write_outcome. Every other verb is a read and carries none. TestTheAdminWriteBoundaryCoversTheWriteVerbs
// keeps it equal to the write list that partitions AdminCommands.
var adminStateChanging = []string{AdminCreateDatabase, AdminCreateBucket, AdminAlterBucket, AdminDropBucket, AdminAlterDatabase,
	AdminSeedingRetry, AdminSeedingForget, AdminFinalize, AdminJoin, AdminPromote, AdminLeave, AdminRemoveNode, AdminReplaceNode,
	AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole, AdminSyncDatabase}

// isAdminWrite says whether cmd changes state.
func isAdminWrite(cmd string) bool { return slices.Contains(adminStateChanging, cmd) }

// adminWriteBoundary is the default every error of a state-changing admin command takes on its way out. The
// commands whose steps carry their own tags (the database and bucket commands, which run under a stepGuard,
// and the user commands, which tag at the proposal) keep them, and an untagged error is unknown. The others
// (membership, seeding, finalize, sync, and an alter to durable, which proposes and then syncs) run several
// steps with no guard, so a tag inside their error describes one step and not the command: they answer
// unknown whatever the tree holds.
func adminWriteBoundary(req RingAdminRequest, err error) error {
	switch req.Cmd {
	case AdminCreateDatabase, AdminCreateBucket, AdminAlterBucket, AdminDropBucket, AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole:
		return atWriteBoundary(err)
	case AdminAlterDatabase:
		if req.Durability == "" {
			return atWriteBoundary(err)
		}
	}
	return unknownOutcome(err)
}
