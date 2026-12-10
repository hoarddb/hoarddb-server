package wire

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// outcomeMemberOf reads write_outcome from an OpError payload as raw BSON, so it needs no field of
// RingError. found is false when the member is absent.
func outcomeMemberOf(t *testing.T, payload []byte) (word string, found bool) {
	t.Helper()
	value, err := bson.Raw(payload).LookupErr("write_outcome")
	if err != nil {
		return "", false
	}
	word, ok := value.StringValueOK()
	if !ok {
		t.Fatalf("write_outcome is not a string in %x", payload)
	}
	return word, true
}

// requireOutcome fails unless frame is an UNAVAILABLE OpError whose write_outcome is want; an empty want
// means the member must be absent.
func requireOutcome(t *testing.T, frame *transport.Frame, want string) {
	t.Helper()
	if frame.Opcode != transport.OpError {
		t.Fatalf("answered %s %x, want OpError", frame.Opcode, frame.Payload)
	}
	code, err := bson.Raw(frame.Payload).LookupErr("code")
	if err != nil || code.Int32() != int32(cluster.CodeUnavailable) {
		t.Fatalf("the refusal is not UNAVAILABLE: %x", frame.Payload)
	}
	got, found := outcomeMemberOf(t, frame.Payload)
	if want == "" && found {
		t.Fatalf("write_outcome %q on a frame that must carry none: %x", got, frame.Payload)
	}
	if want != "" && got != want {
		t.Fatalf("write_outcome is %q (present %v), want %q: %x", got, found, want, frame.Payload)
	}
}

// commitFaultAdvancer wraps the owner's advancer so a test can make the commit of one write fail the way
// the store does: committed and not synced (the write is applied and readable), or not committed at all
// after the log append (row 9: the position is durable and its apply failed). Wrapping hides the pipelined
// advancer, so the write takes the plain order path, which tags the same constructors.
type commitFaultAdvancer struct {
	PairAdvancer
	fail func(batch storage.KVBatch) error
}

type commitFaultBatch struct {
	storage.KVBatch
	fail func(batch storage.KVBatch) error
}

func (b commitFaultBatch) Commit(bool) error { return b.fail(b.KVBatch) }

func (a commitFaultAdvancer) Advance(slot uint16, db uint64, step AdvanceStep) error {
	commit := step.Commit
	step.Commit = func(batch storage.KVBatch, sync bool) error {
		return commit(commitFaultBatch{KVBatch: batch, fail: a.fail}, sync)
	}
	return a.PairAdvancer.Advance(slot, db, step)
}

var errTestDiskOnFire = errors.New("the disk is on fire")

// failedSyncCommit commits the batch without a sync and reports the sync failed.
func failedSyncCommit(batch storage.KVBatch) error {
	if err := batch.Commit(false); err != nil {
		return err
	}
	return fmt.Errorf("syncing the store: %w", storage.ErrCommittedNotSynced)
}

// failedApplyCommit discards the batch: the log holds the entry and the store does not.
func failedApplyCommit(batch storage.KVBatch) error {
	batch.Discard()
	return errTestDiskOnFire
}

// outcomeBox is a one-voter cluster node with database app and the bucket Box (document b1), served by a ring
// handler with no login, and the push request every write test sends.
type outcomeBox struct {
	node    *Node
	handler transport.RequestHandler
	env     *u66Env
}

func newOutcomeBox(t *testing.T) *outcomeBox {
	t.Helper()
	node, _ := bpOpenWrapped(t, t.TempDir())
	bpBox(t, node)
	bpAwaitReconciled(t, node)
	handler, err := NewRingHandler(node, u66Next, u70AllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := node.bucket(context.Background(), u30iDB, "Box")
	if err != nil {
		t.Fatal(err)
	}
	return &outcomeBox{node: node, handler: handler, env: &u66Env{node: node, ref: ref}}
}

func (box *outcomeBox) push(t *testing.T, label string) RingKeyedRequest {
	t.Helper()
	arg := u66Arg(t, func() ([]byte, error) { return encodeElementArg(u66Item(t, label)) })
	return box.env.verb(t, "b1", "Queue", cluster.VerbPush, arg)
}

func (box *outcomeBox) send(t *testing.T, req RingKeyedRequest) *transport.Frame {
	t.Helper()
	payload, err := EncodeRingKeyed(req)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := box.handler(context.Background(), transport.NewFrameWithID(transport.OpRingKeyed, u66ID(), payload))
	if err != nil {
		t.Fatal(err)
	}
	return frame
}

// TestANotSyncedWriteAnswersUnavailableUnknown: the write is applied and readable and a crash can lose it, so
// the client is told UNAVAILABLE with an unknown outcome, never applied.
func TestANotSyncedWriteAnswersUnavailableUnknown(t *testing.T) {
	box := newOutcomeBox(t)
	box.node.writer.cfg.Advancer = commitFaultAdvancer{PairAdvancer: box.node.writer.cfg.Advancer, fail: failedSyncCommit}
	requireOutcome(t, box.send(t, box.push(t, "a")), "unknown")
}

// TestAnApplyFailureAnswersByTheAnswersOutcome: a position whose apply failed is applied only when the answer
// the write got says so; an answer the node could not vouch for is unknown. The vouched row runs the write
// path; the unvouched row builds the error the way the write path does, because a one-voter node always
// vouches (machine.Answer's lease check is waived at one member).
func TestAnApplyFailureAnswersByTheAnswersOutcome(t *testing.T) {
	t.Run("a vouched answer is applied", func(t *testing.T) {
		box := newOutcomeBox(t)
		// Only the write's own commit fails: the replay that follows commits through the same advancer, and a
		// replay that failed too would be a different refusal (the pair could not be recovered).
		var failedOnce atomic.Bool
		box.node.writer.cfg.Advancer = commitFaultAdvancer{PairAdvancer: box.node.writer.cfg.Advancer, fail: func(batch storage.KVBatch) error {
			if failedOnce.CompareAndSwap(false, true) {
				return failedApplyCommit(batch)
			}
			return batch.Commit(false)
		}}
		requireOutcome(t, box.send(t, box.push(t, "a")), "applied")
	})
	for _, row := range []struct {
		name    string
		outcome machine.Outcome
		want    string
	}{
		{"an applied answer", machine.OutcomeApplied, "applied"},
		{"an applied_degraded answer", machine.OutcomeAppliedDegraded, "applied"},
		{"an unvouched answer (the lease lapsed at answer time)", machine.OutcomeUnknown, "unknown"},
	} {
		t.Run(row.name, func(t *testing.T) {
			node, _ := u63Fresh(t)
			server := &ringServer{node: node, authz: u70AllowAll{}}
			err := bucketApplyFailureError("app", "Box", WriteAnswer{Outcome: row.outcome, ApplyFailure: errTestDiskOnFire})
			frame, ferr := server.writeFailure(transport.NewFrameWithID(transport.OpRingKeyed, [16]byte{1}, nil), err)
			if ferr != nil {
				t.Fatal(ferr)
			}
			requireOutcome(t, frame, row.want)
		})
	}
}

// TestAHeldPairWriteAnswersNotApplied: an insert the owner held took no position and wrote nothing.
func TestAHeldPairWriteAnswersNotApplied(t *testing.T) {
	node, _ := u63Fresh(t)
	node.coord = NewCoordinator(CoordinatorConfig{Sender: heldSender{}})
	handler, err := NewRingHandler(node, u66Next, u70AllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := node.bucket(context.Background(), u30iDB, "Box")
	if err != nil {
		t.Fatal(err)
	}
	env := &u66Env{node: node, ref: ref}
	payload, err := EncodeRingKeyed(env.doc(t, cluster.OpInsert, "held-1", "one"))
	if err != nil {
		t.Fatal(err)
	}
	frame, err := handler(context.Background(), transport.NewFrameWithID(transport.OpRingKeyed, u66ID(), payload))
	if err != nil {
		t.Fatal(err)
	}
	requireOutcome(t, frame, "not_applied")
}

// contextEndedAdvancer is an advancer whose Advance ends on the caller's context before it runs the step.
type contextEndedAdvancer struct{ PairAdvancer }

func (contextEndedAdvancer) Advance(uint16, uint64, AdvanceStep) error {
	return context.DeadlineExceeded
}

// TestAnUntaggedWriteErrorAnswersUnknownNeverNotApplied: an error no site tagged is unknown at the write
// boundary: a context that ended inside Advance may have ended after the append. A carrier tree answers the
// least certain word in it.
func TestAnUntaggedWriteErrorAnswersUnknownNeverNotApplied(t *testing.T) {
	t.Run("a context that ended inside Advance", func(t *testing.T) {
		box := newOutcomeBox(t)
		box.node.writer.cfg.Advancer = contextEndedAdvancer{box.node.writer.cfg.Advancer}
		requireOutcome(t, box.send(t, box.push(t, "a")), "unknown")
	})
}

// TestAReadUnavailableCarriesNoOutcome: [GUARD] a read that answers UNAVAILABLE has no write to describe.
func TestAReadUnavailableCarriesNoOutcome(t *testing.T) {
	node, _ := u63Fresh(t)
	ref, err := node.bucket(context.Background(), u30iDB, "Box")
	if err != nil {
		t.Fatal(err)
	}
	server := &ringServer{node: node, authz: u70AllowAll{}}
	server.bucketLookup = func(context.Context, uint64, func(database, bucket string) error) (bucketRef, error) {
		return bucketRef{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: "the bucket could not be looked up. Nothing was done. Retry"}
	}
	env := &u66Env{node: node, ref: ref}
	payload, err := EncodeRingKeyed(env.read(t, RingClassGet, "b1", "", 0))
	if err != nil {
		t.Fatal(err)
	}
	frame, err := server.keyed(context.Background(), transport.NewFrameWithID(transport.OpRingKeyed, u66ID(), payload))
	if err != nil {
		t.Fatal(err)
	}
	requireOutcome(t, frame, "")
}

// TestALogAppendFailingAfterTheWriteAnswersUnknown: a failed log append may have left its entry in the file
// (an fsync failure after the write), so the answer is never not_applied.
func TestALogAppendFailingAfterTheWriteAnswersUnknown(t *testing.T) {
	node, wrapped := bpOpenWrapped(t, t.TempDir())
	bpBox(t, node)
	bpAwaitReconciled(t, node)
	handler, err := NewRingHandler(node, u66Next, u70AllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := node.bucket(context.Background(), u30iDB, "Box")
	if err != nil {
		t.Fatal(err)
	}
	box := &outcomeBox{node: node, handler: handler, env: &u66Env{node: node, ref: ref}}
	wrapped.failing.Store(true)
	frame := box.send(t, box.push(t, "a"))
	requireOutcome(t, frame, "unknown")
}

var errUntaggedAdmin = errors.New("an admin read could not finish")

// requireOutcomeOfError answers err through the funnel every ring frame uses and checks the member.
func requireOutcomeOfError(t *testing.T, err error, want string) {
	t.Helper()
	node, _ := u63Fresh(t)
	server := &ringServer{node: node, authz: u70AllowAll{}}
	frame, ferr := server.writeFailure(transport.NewFrameWithID(transport.OpRingKeyed, [16]byte{1}, nil), err)
	if ferr != nil {
		t.Fatal(ferr)
	}
	requireOutcome(t, frame, want)
}

func refusedWrite() error {
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: "the write was not ordered. Nothing was written. Retry"}
}

// TestACarrierTreeAnswersTheLeastCertainWord: an error that holds two tags answers the one that claims
// least, wherever they sit in the tree (a chain, or the branches of a join), so a wrapper that says
// not_applied around an applied or an unknown error never makes the write look safe to repeat.
func TestACarrierTreeAnswersTheLeastCertainWord(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"one tag", notApplied(refusedWrite()), "not_applied"},
		{"not_applied joined with applied", errors.Join(notApplied(refusedWrite()), appliedWrite(errTestDiskOnFire)), "applied"},
		{"applied joined with not_applied", errors.Join(appliedWrite(refusedWrite()), notApplied(errTestDiskOnFire)), "applied"},
		{"not_applied around unknown", notApplied(fmt.Errorf("writing: %w", unknownOutcome(refusedWrite()))), "unknown"},
		{"applied around unknown, in a multi-%w error", appliedWrite(fmt.Errorf("a: %w, b: %w", errTestDiskOnFire, unknownOutcome(refusedWrite()))), "unknown"},
		{"a tag under an untagged wrapper", fmt.Errorf("writing to app.Box: %w", notApplied(refusedWrite())), "not_applied"},
	} {
		t.Run(tc.name, func(t *testing.T) { requireOutcomeOfError(t, tc.err, tc.want) })
	}
}

// TestAJoinWithAnUntaggedBranchIsUnknownInAWrite: errors.Join(notApplied(x), y) says nothing about y, which may
// have come after the append, so inside a write the least certain word is unknown.
func TestAJoinWithAnUntaggedBranchIsUnknownInAWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"join of a tag and an untagged error", errors.Join(notApplied(refusedWrite()), errTestDiskOnFire), "unknown"},
		{"multi-%w of a tag and an untagged error", fmt.Errorf("a: %w, b: %w", errTestDiskOnFire, notApplied(refusedWrite())), "unknown"},
		{"join of two tags", errors.Join(notApplied(refusedWrite()), notApplied(errTestDiskOnFire)), "not_applied"},
		{"an untagged branch under a tag", notApplied(errors.Join(errTestDiskOnFire, refusedWrite())), "not_applied"},
	} {
		t.Run(tc.name, func(t *testing.T) { requireOutcomeOfError(t, atWriteBoundary(tc.err), tc.want) })
	}
}

// TestATagIsOnlyWrittenOnUnavailable: the member is for UNAVAILABLE; a tagged refusal with another code
// answers that code with no member, and an error no site tagged is left alone by the funnel.
func TestATagIsOnlyWrittenOnUnavailable(t *testing.T) {
	node, _ := u63Fresh(t)
	server := &ringServer{node: node, authz: u70AllowAll{}}
	invalid := notApplied(&cluster.Error{Code: cluster.CodeInvalidArgument, Message: "the document is not valid. Nothing was written. Fix it"})
	frame, err := server.writeFailure(transport.NewFrameWithID(transport.OpRingKeyed, [16]byte{1}, nil), invalid)
	if err != nil {
		t.Fatal(err)
	}
	if word, found := outcomeMemberOf(t, frame.Payload); found {
		t.Fatalf("an INVALID_ARGUMENT carries write_outcome %q", word)
	}
	requireOutcomeOfError(t, errUntaggedAdmin, "")
}

// TestTheWriteBoundaryKeepsATagAndDefaultsTheRest: an error with no tag in its tree is unknown at the
// boundary; one that has a tag keeps it, whatever it is.
func TestTheWriteBoundaryKeepsATagAndDefaultsTheRest(t *testing.T) {
	requireOutcomeOfError(t, atWriteBoundary(errUntaggedAdmin), "unknown")
	requireOutcomeOfError(t, atWriteBoundary(&cluster.Error{Code: cluster.CodeUnavailable, Message: "unreachable"}), "unknown")
	requireOutcomeOfError(t, atWriteBoundary(notApplied(refusedWrite())), "not_applied")
	requireOutcomeOfError(t, atWriteBoundary(appliedWrite(refusedWrite())), "applied")
	if atWriteBoundary(nil) != nil {
		t.Fatal("the boundary made an error out of nil")
	}
}

// TestAForwardedRefusalAnswersUnknown: the owner of a forwarded write refuses with a code and a text and
// nothing else (the internode reply has no member for the outcome), so the entry node cannot know. Both
// refusals an owner builds from what it knows, a held pair (nothing written) and a failed apply (durable),
// reach the client as unknown, and a tag the owner had on its own error does not cross.
func TestAForwardedRefusalAnswersUnknown(t *testing.T) {
	for _, tc := range []struct {
		name  string
		owner error
	}{
		{"the owner held the pair", notApplied(&cluster.Error{Code: cluster.CodeUnavailable, Message: "the forwarded write to slot 7 was not ordered on node-b because a handoff holds the pair. Nothing was written. Retry it in a few seconds"})},
		{"the owner's apply failed", appliedWrite(&cluster.Error{Code: cluster.CodeUnavailable, Message: "the forwarded write to slot 7 of database \"app\" is durable at 4:9 on node-b but applying it failed. Retry it with the same request id"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sent *cluster.Error
			if !errors.As(tc.owner, &sent) {
				t.Fatal("the owner's error is not a refusal")
			}
			_, received := DecodeForwardWriteReply(EncodeForwardRefusal(sent))
			if _, tagged := outcomeOf(received); tagged {
				t.Fatalf("the owner's tag crossed the internode reply: %v", received)
			}
			requireOutcomeOfError(t, atWriteBoundary(fmt.Errorf("writing to app.Box: %w", received)), "unknown")
		})
	}
}

// TestATaggedErrorOnAnAdminOrReadFrameCarriesNoOutcome: a multi-step admin command wraps the tagged error of
// one step, and a read can meet a tagged site shared with writes; neither frame is a keyed write, so neither
// may answer a word. A tag that survived to the frame would call a create whose first step applied not_applied.
func TestATaggedErrorOnAnAdminOrReadFrameCarriesNoOutcome(t *testing.T) {
	node, _ := u63Fresh(t)
	server := &ringServer{node: node, authz: u70AllowAll{}}
	for _, tag := range []struct {
		name string
		err  error
	}{
		{"not_applied", fmt.Errorf("creating the declaration: %w", notApplied(refusedWrite()))},
		{"applied", fmt.Errorf("creating the declaration: %w", appliedWrite(refusedWrite()))},
	} {
		t.Run("admin "+tag.name, func(t *testing.T) {
			frame, err := server.failure(transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{1}, nil), tag.err)
			if err != nil {
				t.Fatal(err)
			}
			requireOutcome(t, frame, "")
		})
		t.Run("read "+tag.name, func(t *testing.T) {
			ref, err := node.bucket(context.Background(), u30iDB, "Box")
			if err != nil {
				t.Fatal(err)
			}
			server.bucketLookup = func(context.Context, uint64, func(database, bucket string) error) (bucketRef, error) {
				return bucketRef{}, tag.err
			}
			env := &u66Env{node: node, ref: ref}
			payload, err := EncodeRingKeyed(env.read(t, RingClassGet, "b1", "", 0))
			if err != nil {
				t.Fatal(err)
			}
			frame, err := server.keyed(context.Background(), transport.NewFrameWithID(transport.OpRingKeyed, u66ID(), payload))
			if err != nil {
				t.Fatal(err)
			}
			requireOutcome(t, frame, "")
		})
	}
}
