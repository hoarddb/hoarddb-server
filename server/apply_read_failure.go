package server

import (
	"context"
	"fmt"

	"github.com/hoarddb/hoarddb-server/store"
)

// readApplyFailure marks a handler's pre-write store read failure as the store
// failing, not the request being refused, without changing the message a
// client sees. The replica's push branch reads the mark from the apply outcome
// and leaves the entry unapplied for the owner to re-send, instead of
// recording a divergence (BUG-0583).
type readApplyFailure struct{ err error }

func (f readApplyFailure) Error() string { return f.err.Error() }
func (f readApplyFailure) Unwrap() error { return f.err }

// Is makes errors.Is(marked, store.ErrApplyFailed) true and lets every other
// target fall through to the wrapped error.
func (f readApplyFailure) Is(target error) bool { return target == store.ErrApplyFailed }

// markReadApplyFailure marks a store read a handler failed as an apply failure,
// as the write path's store marks its own. A nil error stays nil.
func markReadApplyFailure(err error) error {
	if err == nil {
		return nil
	}
	return readApplyFailure{err: err}
}

// recordReadApplyFailure records a handler's store read failure where a failed
// write is recorded. The read failed before store.Apply ran, so Apply never
// carried the sequence: the entry is logged and shipped, a later write moves
// the bucket's applied_seq past it, and replay would skip it for good, leaving
// the owner's copy without a write its replicas hold (BUG-0584). The sequence
// is carried on the bucket's engine, so the next apply writes it into
// failed_seqs and replay retries it. noteApplyOutcome then does the rest as for
// a failed Put: the outcome's storeFailure (a replica leaves the entry for its
// owner to re-send, BUG-0583), the owed registry that holds WAL retention
// until the retry (backed by the carry, so not a phantom), the carry table and
// the store-key log line. Only the owner's live apply and replay carry
// (ApplyInfo.Record).
func (s *Server) recordReadApplyFailure(ctx context.Context, write appliedWrite, readErr error) {
	write.b.owedApplies().CarryFailure(applyInfoFrom(ctx, s))
	s.noteApplyOutcome(ctx, write, readErr)
}

// settleReplayedNoEffect consumes the sequence of a replayed update that found
// nothing to write, so a failed read recorded in failed_seqs does not stay
// there for good and end in a false "lost write" ERROR (BUG-0584). Outside
// replay, and for a sequence that is no recorded failure, it does nothing.
//
// byFilter is a multi-document update: it matched on its replicas, and the
// writes after it may be why it matches nothing here, so beneath the mark it is
// refused as a non-commuting replay is (SA-27) and the loud path reports that
// this copy differs. An update of one document that is gone stays quiet: an
// update never changes whether a document exists, so owner and replica agree.
func (s *Server) settleReplayedNoEffect(ctx context.Context, write appliedWrite, byFilter bool) error {
	if !isReplay(ctx) {
		return nil
	}
	request := store.ApplyRequest{KV: write.b.kv, Slot: write.b.slot, DatabaseID: write.b.databaseID, ID: write.b.id.Load(),
		Info: applyInfoFrom(ctx, s), Owed: write.b.owedApplies()}
	settle := store.SettleNoEffect
	if byFilter {
		settle = store.RefuseNoEffectBeneathMark
	}
	settleErr := settle(request)
	s.noteApplyOutcome(ctx, write, settleErr)
	if settleErr != nil {
		return fmt.Errorf("settling the replayed update of bucket %q in database %q: %w", write.bucket, write.database, settleErr)
	}
	return nil
}
