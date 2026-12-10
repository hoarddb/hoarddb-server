package wire

import "github.com/hoarddb/hoarddb-server/cluster/machine"

// outcomeError tags an error with what the server knows about the write the error answers. The tag
// is written where the error is built, by the code that knows whether anything was written there.
type outcomeError struct {
	outcome string
	err     error
}

func (e *outcomeError) Error() string { return e.err.Error() }
func (e *outcomeError) Unwrap() error { return e.err }

// notApplied tags err: nothing was written and nothing changed, so a resend is safe.
func notApplied(err error) error { return &outcomeError{outcome: WriteNotApplied, err: err} }

// appliedWrite tags err: the write took its position, so only a resend under the same request id is safe.
func appliedWrite(err error) error { return &outcomeError{outcome: WriteApplied, err: err} }

// unknownOutcome tags err: the server cannot say whether the write took effect.
func unknownOutcome(err error) error { return &outcomeError{outcome: WriteUnknown, err: err} }

// outcomeAfterApplyFailure is the tag of an error built from a write whose apply failed after its position
// was taken: applied when the answer the write got says so, unknown when the node could not vouch for it
// (the lease lapsed at answer time, it stopped, it is no longer the owner).
func outcomeAfterApplyFailure(answer WriteAnswer, err error) error {
	switch answer.Outcome {
	case machine.OutcomeApplied, machine.OutcomeAppliedDegraded:
		return appliedWrite(err)
	}
	return unknownOutcome(err)
}

// outcomeRank orders the words by how little they claim: a tree that holds two tags answers the one that
// claims least, so a not_applied wrapped around an applied error is applied, never the reverse.
func outcomeRank(word string) int {
	switch word {
	case WriteUnknown:
		return 2
	case WriteApplied:
		return 1
	}
	return 0
}

// outcomeOf walks the whole tree of err (a chain through Unwrap() error and every branch of Unwrap() []error,
// the shapes of fmt.Errorf with %w and errors.Join) and returns the least certain tag in it. found is false
// when no node of the tree carries one.
func outcomeOf(err error) (word string, found bool) {
	if err == nil {
		return "", false
	}
	if tagged, ok := err.(*outcomeError); ok { //nolint:errorlint // the tree is walked here, node by node
		word, found = tagged.outcome, true
	}
	var children []error
	switch wrapper := err.(type) { //nolint:errorlint // the tree is walked here, node by node
	case interface{ Unwrap() error }:
		children = []error{wrapper.Unwrap()}
	case interface{ Unwrap() []error }:
		children = wrapper.Unwrap()
	}
	for _, child := range children {
		if childWord, childFound := outcomeOf(child); childFound && (!found || outcomeRank(childWord) > outcomeRank(word)) {
			word, found = childWord, true
		}
	}
	return word, found
}

// atWriteBoundary is the default every error of a keyed write takes on its way out: an error no site
// tagged is unknown, because the server cannot rule out that it came after the append. A forgotten site
// therefore degrades to unknown and never to a wrong not_applied. A tag already in the tree stands, unless
// a branch of a join or multi-%w error sits outside every tag: that branch says nothing about the append,
// so the whole error is unknown.
func atWriteBoundary(err error) error {
	if err == nil {
		return nil
	}
	if _, tagged := outcomeOf(err); tagged && !hasUntaggedBranch(err) {
		return err
	}
	return unknownOutcome(err)
}

// hasUntaggedBranch says some branch of a multi-error in err carries no tag anywhere in its subtree and
// is not under a tag itself.
func hasUntaggedBranch(err error) bool {
	if _, tagged := err.(*outcomeError); tagged { //nolint:errorlint // the tree is walked here, node by node
		return false
	}
	switch wrapper := err.(type) { //nolint:errorlint // the tree is walked here, node by node
	case interface{ Unwrap() error }:
		return hasUntaggedBranch(wrapper.Unwrap())
	case interface{ Unwrap() []error }:
		for _, branch := range wrapper.Unwrap() {
			if _, found := outcomeOf(branch); !found || hasUntaggedBranch(branch) {
				return true
			}
		}
	}
	return false
}

// OutcomeNotApplied tags err for a binding outside this package that knows its command was refused before
// anything was appended (the user commands: no leader answered, so nothing changed).
func OutcomeNotApplied(err error) error { return notApplied(err) }

// OutcomeUnknown tags err for a binding outside this package whose command may or may not have been applied.
func OutcomeUnknown(err error) error { return unknownOutcome(err) }

// WriteOutcomeOf is the word the ring would answer for err: the least certain tag in its tree, and whether
// any node of the tree carries one. A binding's tests read it to pin what its refusals claim.
func WriteOutcomeOf(err error) (word string, tagged bool) { return outcomeOf(err) }
