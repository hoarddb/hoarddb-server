package server

import (
	"context"
	"errors"

	"github.com/hoarddb/hoarddb-server/store"
)

// The receiver's rule (replication spec §20.8.3, R-7; build doc step 10b.2).
// A bucket entry that arrives on a stream, other than a create or a drop, is
// judged against the copy it would change:
//
//	the copy is marked outside       refused, awaiting_handoff: it is never
//	                                 applied to again, but for an alter's
//	                                 placement effect
//	                                 (judgeAlterOnOutsideCopy)
//	the entry's term is above        refused, awaiting_handoff: the copy must
//	                                 reach the new term's base first
//	the entry's term is below        passed over and acknowledged, and counted
//	same term, at or below through   passed over and acknowledged (the store)
//	same term, above through         applied
//
// The first three are decided here, before the entry is logged, from the
// placement marks and the copy's term held in memory beside its id. The
// fourth needs the copy's position, which only its state document holds, so
// the store decides it in the batch that would carry the effect
// (store.ApplyInfo.CheckLineage). It is sound because the take-over opens a
// term at every change of owner (step 10b.5): a new owner never writes in its
// copy's old term from a sequence of its own log, which a position of the old
// owner's log would hide. Every comparison is within one incarnation:
// an entry for a copy of another incarnation never reaches this rule
// (dispatch 10a's divergence). Cost: one read of the marks and one atomic
// read of the term per entry; nothing per bucket.

type entryTermCtxKey struct{}

// judgedEntry is what the store judges a replica's stream entry by: the term
// it ships in, and whether its origin sequence is comparable with the copy's
// position.
type judgedEntry struct {
	term          uint64
	checkPosition bool
}

// entryTermFrom is what withEntryTerm attached, and whether it did.
func entryTermFrom(ctx context.Context) (judgedEntry, bool) {
	judged, ok := ctx.Value(entryTermCtxKey{}).(judgedEntry)
	return judged, ok
}

// lineageSkipped reports whether the store passed over a replica's entry by
// the receiver's rule: the copy holds it, or it is of an older term. The
// entry was consumed, so the stream moves past it.
func lineageSkipped(err error) bool {
	return errors.Is(err, store.ErrAlreadyHeld) || errors.Is(err, store.ErrTermBehind)
}
