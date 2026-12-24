package wire

import (
	"errors"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-server/cluster"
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

// boundSaying is bound for a refusal a client reads: once a step has committed, the text also carries
// sentence, which says what the earlier step may have done. The refusal's own text describes the attempt
// that failed ("this attempt wrote nothing"), which is true of the attempt and not of the statement. An
// error bound leaves alone, because the command's last step answered applied, is left alone here too.
func (g *stepGuard) boundSaying(err error, sentence string) error {
	bounded := g.bound(err)
	var last *finalApplied
	if err == nil || g.committed == 0 || errors.As(err, &last) {
		return bounded
	}
	said := &afterCommittedStep{err: bounded, sentence: sentence}
	var coded *cluster.Error
	if errors.As(err, &coded) {
		said.coded = &cluster.Error{Code: coded.Code, Message: joinSentence(coded.Message, sentence)}
	}
	return said
}

// afterCommittedStep is a refusal with one sentence added to what a client reads. The ring answers a
// coded error with its message alone (ringRefusalOf), so the lengthened message is a coded error that
// errors.As finds first; the refusal as it was built stays in the tree for its tag and its cause.
type afterCommittedStep struct {
	err      error
	coded    *cluster.Error
	sentence string
}

func (e *afterCommittedStep) Error() string { return joinSentence(e.err.Error(), e.sentence) }

// Unwrap gives the lengthened coded refusal first, when the refusal was coded, then the refusal itself.
func (e *afterCommittedStep) Unwrap() []error {
	if e.coded == nil {
		return []error{e.err}
	}
	return []error{e.coded, e.err}
}

// joinSentence is text followed by sentence, with a full stop between them when text has none.
func joinSentence(text, sentence string) string {
	if strings.HasSuffix(text, ".") {
		return text + " " + sentence
	}
	return text + ". " + sentence
}

// adminStateChanging lists the RING_ADMIN verbs that change state, so their UNAVAILABLE may carry
// write_outcome. Every other verb is a read and carries none. TestTheAdminWriteBoundaryCoversTheWriteVerbs
// keeps it equal to the write list that partitions AdminCommands.
var adminStateChanging = []string{AdminCreateDatabase, AdminCreateBucket, AdminAlterBucket, AdminDropBucket, AdminAlterDatabase,
	AdminSeedingRetry, AdminSeedingForget, AdminFinalize, AdminJoin, AdminPromote, AdminLeave, AdminRemoveNode, AdminReplaceNode,
	AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole, AdminSyncDatabase, AdminAlterCluster}

// isAdminWrite says whether cmd changes state.
func isAdminWrite(cmd string) bool { return slices.Contains(adminStateChanging, cmd) }

// adminWriteBoundary is the default every error of a state-changing admin command takes on its way out. The
// commands whose steps carry their own tags (the database and bucket commands, which run under a stepGuard,
// the user commands, which tag at the proposal, and alter_cluster, whose one proposal is tagged by propose) keep
// them, and an untagged error is unknown. The others
// (membership, seeding, finalize, sync, and an alter to durable, which proposes and then syncs) run several
// steps with no guard, so a tag inside their error describes one step and not the command: they answer
// unknown whatever the tree holds.
func adminWriteBoundary(req RingAdminRequest, err error) error {
	switch req.Cmd {
	case AdminCreateDatabase, AdminCreateBucket, AdminAlterBucket, AdminDropBucket, AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole, AdminAlterCluster:
		return atWriteBoundary(err)
	case AdminAlterDatabase:
		if req.Durability == "" {
			return atWriteBoundary(err)
		}
	}
	return unknownOutcome(err)
}
