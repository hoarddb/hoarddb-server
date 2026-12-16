package wire

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/transport"
)

// outcomeSender wraps the node's Sender so a test can change what the n-th write of a command answers. The
// write is applied for real first unless the script says it was never ordered (a hold), so a later step of
// the same command meets the state the earlier ones left.
type outcomeSender struct {
	inner Sender
	mu    sync.Mutex
	next  int
	// script answers write n. apply runs the real write.
	script func(n int, apply func() (WriteAnswer, error)) (WriteAnswer, error)
}

func (s *outcomeSender) Write(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
	s.mu.Lock()
	n := s.next
	s.next++
	s.mu.Unlock()
	apply := func() (WriteAnswer, error) { return s.inner.Write(ctx, req) }
	if s.script == nil {
		return apply()
	}
	return s.script(n, apply)
}

// outcomeBumper is the schema bump of a command under test: calls before failFrom commit for real, the rest
// answer err.
type outcomeBumper struct {
	inner    SchemaBumper
	failFrom int
	err      error
	mu       sync.Mutex
	calls    int
}

func (b *outcomeBumper) BumpSchema(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error {
	b.mu.Lock()
	b.calls++
	call := b.calls
	b.mu.Unlock()
	if b.err != nil && call >= b.failFrom {
		return b.err
	}
	return b.inner.BumpSchema(ctx, dbID, from, to, note)
}

// The scripts a row names. Each answers write n and leaves every other write to the node.
var (
	// heldAt answers the n-th write as a hold: the pair took no position and nothing was written.
	heldAt = func(at int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
		return func(n int, apply func() (WriteAnswer, error)) (WriteAnswer, error) {
			if n == at {
				return WriteAnswer{Held: true, HoldCause: "a handoff is finishing"}, nil
			}
			return apply()
		}
	}
	// applyFailsAt applies the n-th write and then says its apply failed on this node, with the outcome
	// machine.Answer gave it.
	applyFailsAt = func(at int, outcome machine.Outcome) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
		return func(n int, apply func() (WriteAnswer, error)) (WriteAnswer, error) {
			answer, err := apply()
			if n == at && err == nil {
				answer.ApplyFailure, answer.Outcome = errors.New("the store could not apply the batch"), outcome
			}
			return answer, err
		}
	}
	// answersAt applies the n-th write and answers it with the outcome and no failure.
	answersAt = func(at int, outcome machine.Outcome) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
		return func(n int, apply func() (WriteAnswer, error)) (WriteAnswer, error) {
			answer, err := apply()
			if n == at && err == nil {
				answer.Outcome, answer.CopiesConfirmed = outcome, 1
			}
			return answer, err
		}
	}
	// unknownFrom answers the n-th write and every later one unknown without applying it: an owner that
	// never vouches again, past a drop's repeats of a step (BUG-1156).
	unknownFrom = func(at int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
		return func(n int, apply func() (WriteAnswer, error)) (WriteAnswer, error) {
			if n >= at {
				return WriteAnswer{Outcome: machine.OutcomeUnknown}, nil
			}
			return apply()
		}
	}
	// refusesAt fails the n-th write with err before it is ordered.
	refusesAt = func(at int, refusal error) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
		return func(n int, apply func() (WriteAnswer, error)) (WriteAnswer, error) {
			if n == at {
				return WriteAnswer{}, refusal
			}
			return apply()
		}
	}
)

func unavailableRefusal() error {
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: "the pair is not ready. Nothing was written. Retry"}
}

// adminOutcomeRow is one case of a command under fault injection: what the n-th step does and the word the
// frame must carry.
type adminOutcomeRow struct {
	name   string
	script func(int, func() (WriteAnswer, error)) (WriteAnswer, error)
	// bump, when set, makes every bump from the first answer this error.
	bump error
	want string
}

// adminFrame serves one admin request through the real handler and returns the frame that answered it.
func adminFrame(t *testing.T, node *Node, request RingAdminRequest) *transport.Frame {
	t.Helper()
	handler, err := NewRingHandler(node, u66Next, u70AllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	body, err := EncodeRingAdmin(request)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := handler(context.Background(), transport.NewFrameWithID(transport.OpRingAdmin, u66ID(), body))
	if err != nil {
		t.Fatal(err)
	}
	return frame
}

// TestCreateAlterDropOutcomes: a create, an alter and a drop answer the write_outcome of one attempt, and
// only the first step of a command may say not_applied. Each row injects the fault into one step of the real
// command and reads the member from the frame the handler answers.
//
// [RED on the base: no admin frame carries write_outcome, so every row's member is absent]
func TestCreateAlterDropOutcomes(t *testing.T) {
	t.Run("create_bucket", func(t *testing.T) {
		node, _ := u30iFresh(t)
		base := node.creator.cfg
		// The create writes the reverse-index document (step 1), then the declaration (step 2).
		for i, row := range []adminOutcomeRow{
			{name: "held at the first step", script: heldAt(0), want: "not_applied"},
			{name: "held at the second step, after the first committed", script: heldAt(1), want: "unknown"},
			{name: "apply failure of the first step, which the answer vouched for", script: applyFailsAt(0, machine.OutcomeApplied), want: "unknown"},
			{name: "apply failure the node cannot vouch for", script: applyFailsAt(0, machine.OutcomeUnknown), want: "unknown"},
			{name: "degraded at the first step", script: answersAt(0, machine.OutcomeAppliedDegraded), want: "unknown"},
			{name: "apply failure of the last step, which the answer vouched for", script: applyFailsAt(1, machine.OutcomeApplied), want: "applied"},
			{name: "degraded at the last step", script: answersAt(1, machine.OutcomeAppliedDegraded), want: "applied"},
			{name: "apply failure of the last step the node cannot vouch for", script: applyFailsAt(1, machine.OutcomeUnknown), want: "unknown"},
			{name: "an unknown outcome at the first step", script: answersAt(0, machine.OutcomeUnknown), want: "unknown"},
			{name: "a not_applied refusal of the first step", script: refusesAt(0, notApplied(unavailableRefusal())), want: "not_applied"},
			{name: "the same refusal at the second step", script: refusesAt(1, notApplied(unavailableRefusal())), want: "unknown"},
			{name: "an untagged error at the first step", script: refusesAt(0, errors.New("the log is gone")), want: "unknown"},
		} {
			t.Run(row.name, func(t *testing.T) {
				config := base
				config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: row.script}
				node.creator = NewCreateBucket(config)
				frame := adminFrame(t, node, RingAdminRequest{Cmd: AdminCreateBucket, Database: u30iDB, Name: fmt.Sprintf("Order%d", i), Fields: u75Fields()})
				requireOutcome(t, frame, row.want)
			})
		}
	})

	t.Run("alter_bucket", func(t *testing.T) {
		node, _ := u30iFresh(t)
		ctx := context.Background()
		base := node.alterer.cfg
		// The alter writes the pending declaration (step 1), then commits the bump (step 2).
		for i, row := range []adminOutcomeRow{
			{name: "held at the declaration write", script: heldAt(0), want: "not_applied"},
			{name: "apply failure of the declaration write, which is not the last step", script: applyFailsAt(0, machine.OutcomeApplied), want: "unknown"},
			{name: "apply failure the node cannot vouch for", script: applyFailsAt(0, machine.OutcomeUnknown), want: "unknown"},
			{name: "degraded declaration write", script: answersAt(0, machine.OutcomeAppliedDegraded), want: "unknown"},
			{name: "an unknown outcome of the declaration write", script: answersAt(0, machine.OutcomeUnknown), want: "unknown"},
			{name: "the bump gave up before it was sent, after the declaration committed", bump: notApplied(unavailableRefusal()), want: "unknown"},
			{name: "the bump was sent and its outcome is unknown", bump: unknownOutcome(unavailableRefusal()), want: "unknown"},
		} {
			t.Run(row.name, func(t *testing.T) {
				bucket := fmt.Sprintf("Alt%d", i)
				if _, err := node.CreateBucket(ctx, u30iDB, bucket, Field{Name: "Name", Type: "string"}); err != nil {
					t.Fatal(err)
				}
				config := base
				config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: row.script}
				if row.bump != nil {
					config.Bumper = &outcomeBumper{inner: config.Bumper, failFrom: 1, err: row.bump}
				}
				node.alterer = NewAlterBucket(config)
				frame := adminFrame(t, node, RingAdminRequest{Cmd: AdminAlterBucket, Database: u30iDB, Bucket: bucket, Add: []RingAdminField{{Name: "Extra", Type: "string"}}, Drop: []string{}})
				requireOutcome(t, frame, row.want)
			})
		}
		t.Run("a repeat that finds its change in force and gives up at the bump says not_applied", func(t *testing.T) {
			bucket := "AltAgain"
			node.alterer = NewAlterBucket(base)
			if _, err := node.CreateBucket(ctx, u30iDB, bucket, Field{Name: "Name", Type: "string"}); err != nil {
				t.Fatal(err)
			}
			request := RingAdminRequest{Cmd: AdminAlterBucket, Database: u30iDB, Bucket: bucket, Add: []RingAdminField{{Name: "Extra", Type: "string"}}, Drop: []string{}}
			if reply := adminFrame(t, node, request); reply.Opcode != transport.OpRingReply {
				t.Fatalf("the first alter answered %s %x", reply.Opcode, reply.Payload)
			}
			config := base
			config.Bumper = &outcomeBumper{inner: config.Bumper, failFrom: 1, err: notApplied(unavailableRefusal())}
			node.alterer = NewAlterBucket(config)
			// No write ran in this command, so the bump is its first step.
			requireOutcome(t, adminFrame(t, node, request), "not_applied")
		})
	})

	t.Run("drop_bucket", func(t *testing.T) {
		node, _ := u30iFresh(t)
		ctx := context.Background()
		base := node.dropper.cfg
		// The drop writes the dropping marker (step 1) and the reverse-index marker (step 2), then commits
		// the bump (step 3); the sweep is the node's own loop and answers nothing to the caller.
		for i, row := range []adminOutcomeRow{
			{name: "held at the dropping marker", script: heldAt(0), want: "not_applied"},
			{name: "held at the reverse-index marker, after the marker committed", script: heldAt(1), want: "unknown"},
			{name: "apply failure of the marker, which is not the last step", script: applyFailsAt(0, machine.OutcomeApplied), want: "unknown"},
			{name: "apply failure of the marker the node cannot vouch for", script: applyFailsAt(0, machine.OutcomeUnknown), want: "unknown"},
			{name: "apply failure of the second write", script: applyFailsAt(1, machine.OutcomeApplied), want: "unknown"},
			{name: "degraded marker", script: answersAt(0, machine.OutcomeAppliedDegraded), want: "unknown"},
			{name: "an unknown outcome of the marker on every try", script: unknownFrom(0), want: "unknown"},
			{name: "the bump gave up before it was sent, after two writes committed", bump: notApplied(unavailableRefusal()), want: "unknown"},
			{name: "the bump was sent and its outcome is unknown", bump: unknownOutcome(unavailableRefusal()), want: "unknown"},
		} {
			t.Run(row.name, func(t *testing.T) {
				bucket := fmt.Sprintf("Drop%d", i)
				if _, err := node.CreateBucket(ctx, u30iDB, bucket, Field{Name: "Name", Type: "string"}); err != nil {
					t.Fatal(err)
				}
				config := base
				config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: row.script}
				if row.bump != nil {
					config.Bumper = &outcomeBumper{inner: config.Bumper, failFrom: 1, err: row.bump}
				}
				node.dropper = NewDropBucket(config)
				frame := adminFrame(t, node, RingAdminRequest{Cmd: AdminDropBucket, Database: u30iDB, Bucket: bucket, Confirm: bucket})
				requireOutcome(t, frame, row.want)
			})
		}
	})
}

// TestADropHeldAtItsFourthWriteIsUnknown: the synchronous drop writes the marker, the reverse-index marker, the
// swept bitmap and then deletes the declaration; a hold at the declaration delete follows three committed
// steps and must not say that nothing was changed.
//
// [RED on the base: the hold answers an untagged error, which the funnel leaves without a member]
func TestADropHeldAtItsFourthWriteIsUnknown(t *testing.T) {
	node, _ := u30iFresh(t)
	ctx := context.Background()
	if _, err := node.CreateBucket(ctx, u30iDB, "Late", Field{Name: "Name", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	dbID, err := node.database(ctx, u30iDB)
	if err != nil {
		t.Fatal(err)
	}
	config := node.dropper.cfg
	config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: func(n int, apply func() (WriteAnswer, error)) (WriteAnswer, error) {
		if n >= 3 {
			return WriteAnswer{Held: true}, nil
		}
		return apply()
	}}
	runErr := NewDropBucket(config).Run(ctx, dbID, "Late")
	if runErr == nil {
		t.Fatal("the drop finished although its fourth write was held")
	}
	word, found := outcomeOf(runErr)
	if !found || word != WriteUnknown {
		t.Fatalf("the drop held at its fourth write carries outcome %q (tagged %v), want %q", word, found, WriteUnknown)
	}
}

// TestACreateDatabaseThatNeverSentItsCommandIsNotApplied: a create_database whose proposal found no time to be
// sent changed nothing, and its single step is the first.
//
// [RED on the base: no member]
func TestACreateDatabaseThatNeverSentItsCommandIsNotApplied(t *testing.T) {
	node, _ := bpOpenWrapped(t, t.TempDir())
	node.cl.opts.ProposalBudget = 1
	frame := adminFrame(t, node, RingAdminRequest{Cmd: AdminCreateDatabase, Name: "second"})
	requireOutcome(t, frame, "not_applied")
}

// TestNoLaterStepOfACreateAlterOrDropSaysNotApplied: the fault-injection sweep of the step guard. Every kind
// of fault is injected at every write of each verb, and wherever the fault is reached after another write
// committed, the answer is never not_applied. A fault at the first write may say anything the site knows.
func TestNoLaterStepOfACreateAlterOrDropSaysNotApplied(t *testing.T) {
	faults := map[string]func(int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error){
		"held": func(at int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) { return heldAt(at) },
		"tagged not_applied": func(at int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
			return refusesAt(at, notApplied(unavailableRefusal()))
		},
		"untagged": func(at int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
			return refusesAt(at, errors.New("the log is gone"))
		},
		"apply failure": func(at int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
			return applyFailsAt(at, machine.OutcomeApplied)
		},
		"unvouched apply": func(at int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
			return applyFailsAt(at, machine.OutcomeUnknown)
		},
		"degraded": func(at int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
			return answersAt(at, machine.OutcomeAppliedDegraded)
		},
		"unknown outcome": func(at int) func(int, func() (WriteAnswer, error)) (WriteAnswer, error) {
			return answersAt(at, machine.OutcomeUnknown)
		},
	}
	node, _ := u30iFresh(t)
	ctx := context.Background()
	createBase, alterBase, dropBase := node.creator.cfg, node.alterer.cfg, node.dropper.cfg
	wordOf := func(frame *transport.Frame) (string, bool) {
		if frame.Opcode != transport.OpError {
			return "", false
		}
		word, _ := outcomeMemberOf(t, frame.Payload)
		return word, true
	}
	for faultName, fault := range faults {
		label := strings.ReplaceAll(faultName, " ", "")
		for at := range 4 {
			name := fmt.Sprintf("%s at write %d", faultName, at)
			t.Run("create_bucket "+name, func(t *testing.T) {
				config := createBase
				config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: fault(at)}
				node.creator = NewCreateBucket(config)
				word, failed := wordOf(adminFrame(t, node, RingAdminRequest{Cmd: AdminCreateBucket, Database: u30iDB, Name: fmt.Sprintf("Sweep%d%s", at, label), Fields: u75Fields()}))
				if failed && at > 0 && word == WriteNotApplied {
					t.Fatalf("a create that failed at its write %d answered not_applied", at)
				}
			})
			t.Run("alter_bucket "+name, func(t *testing.T) {
				bucket := fmt.Sprintf("SweepAlt%d%s", at, label)
				node.creator = NewCreateBucket(createBase)
				if _, err := node.CreateBucket(ctx, u30iDB, bucket, Field{Name: "Name", Type: "string"}); err != nil {
					t.Fatal(err)
				}
				config := alterBase
				config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: fault(at)}
				node.alterer = NewAlterBucket(config)
				word, failed := wordOf(adminFrame(t, node, RingAdminRequest{Cmd: AdminAlterBucket, Database: u30iDB, Bucket: bucket, Add: []RingAdminField{{Name: "Extra", Type: "string"}}, Drop: []string{}}))
				if failed && at > 0 && word == WriteNotApplied {
					t.Fatalf("an alter that failed at its write %d answered not_applied", at)
				}
			})
			t.Run("drop_bucket "+name, func(t *testing.T) {
				bucket := fmt.Sprintf("SweepDrop%d%s", at, label)
				node.creator = NewCreateBucket(createBase)
				if _, err := node.CreateBucket(ctx, u30iDB, bucket, Field{Name: "Name", Type: "string"}); err != nil {
					t.Fatal(err)
				}
				config := dropBase
				config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: fault(at)}
				node.dropper = NewDropBucket(config)
				word, failed := wordOf(adminFrame(t, node, RingAdminRequest{Cmd: AdminDropBucket, Database: u30iDB, Bucket: bucket, Confirm: bucket}))
				if failed && at > 0 && word == WriteNotApplied {
					t.Fatalf("a drop that failed at its write %d answered not_applied", at)
				}
			})
		}
	}
}

// TestTheAdminWriteBoundaryCoversTheWriteVerbs: the verbs the server wraps are exactly the write list that
// partitions AdminCommands, so a verb added without a decision fails here and in the partition test.
func TestTheAdminWriteBoundaryCoversTheWriteVerbs(t *testing.T) {
	wrapped := slices.Clone(adminStateChanging)
	slices.Sort(wrapped)
	want := slices.Clone(adminWriteVerbs)
	slices.Sort(want)
	if !slices.Equal(wrapped, want) {
		t.Fatalf("the server wraps %v, the write list is %v", wrapped, want)
	}
	for _, read := range adminReadVerbs {
		if isAdminWrite(read) {
			t.Errorf("read verb %s is wrapped as a write", read)
		}
	}
}
