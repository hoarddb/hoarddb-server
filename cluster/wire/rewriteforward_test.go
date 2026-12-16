package wire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The forwarder's half of the declaration-rewrite forward (BUG-1129, BUG-1133), on one real node.
// cluster/wire has no two-member ring, so the other member is a scripted owner on a real peer
// network: the node's own write forwarder (peerLinks) sends to it over a socket, and the owner
// counts every frame it is sent. "Sends no frame" means that count is zero.

// rewriteOwnerName is the member the scripted owner answers as.
const rewriteOwnerName = "n2"

// rewriteOwner is the scripted owner: it records each FORWARD_REWRITE and answers with script.
type rewriteOwner struct {
	mu     sync.Mutex
	frames []transport.Message
	others int
	script func(call int, req transport.Message) ([]byte, error)
}

func (o *rewriteOwner) serve(_ context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
	o.mu.Lock()
	if req.Env.Kind != transport.KindForwardRewrite {
		o.others++
		o.mu.Unlock()
		return nil, fmt.Errorf("%w: the scripted owner serves FORWARD_REWRITE only, not kind 0x%02x", transport.ErrInvalidKind, req.Env.Kind)
	}
	o.frames = append(o.frames, req)
	call := len(o.frames)
	o.mu.Unlock()
	body, err := o.script(call, req)
	if err != nil {
		return nil, err
	}
	return &transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindForwardRewriteReply}, Body: body}, nil
}

// sent is the FORWARD_REWRITE frames the owner was sent, and how many frames of any other kind.
func (o *rewriteOwner) sent() (rewrites []transport.Message, others int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]transport.Message(nil), o.frames...), o.others
}

// rewriteRig gives node a write forwarder that reaches a scripted owner over a real peer network.
func rewriteRig(t *testing.T, node *Node, script func(call int, req transport.Message) ([]byte, error)) *rewriteOwner {
	t.Helper()
	owner := &rewriteOwner{script: script}
	ownerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ownerNet, err := peer.New(peer.Config{
		Self: rewriteOwnerName, Listener: ownerLn, Addr: func(string) (string, bool) { return "", false },
		Hello: func() transport.Handshake { return transport.Handshake{NodeID: rewriteOwnerName, Incarnation: 1} },
		Data:  owner.serve,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ownerNet.Close() })
	callerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hello := func() transport.Handshake { return transport.Handshake{NodeID: node.cfg.NodeID, Incarnation: 1} }
	callerNet, err := peer.New(peer.Config{
		Self: node.cfg.NodeID, Listener: callerLn, Addr: func(string) (string, bool) { return ownerNet.Addr().String(), true }, Hello: hello,
		BackoffBase: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = callerNet.Close() })
	// Only this test's goroutine forwards on a one-member node, so nothing else reads the field.
	node.writes = &peerLinks{self: node.cfg.NodeID, net: callerNet, hello: hello}
	return owner
}

// rewriteStep is the request a run on node sends for kind of bucket User of database app, built as
// dropRun.write and alterRun.writePending build it, with ran counting the closure's local runs.
func rewriteStep(t *testing.T, node *Node, kind RewriteKind, change AlterChange) (req WriteRequest, ran *int) {
	t.Helper()
	ref, err := node.bucket(context.Background(), u30iDB, "User")
	if err != nil {
		t.Fatal(err)
	}
	spec := RewriteSpec{Kind: kind, BucketID: ref.entry.Decl.BucketID, Name: "User", Change: change}
	op, err := rewriteOp(spec, node.topology.Published(ref.dbID))
	if err != nil {
		t.Fatal(err)
	}
	if kind == RewriteDropSwept {
		op.Fields[0].Value = append([]byte{0x05, 0, 4, 0, 0, 0}, make([]byte, store.SweptBytes)...)
	}
	ran = new(int)
	return WriteRequest{
		Slot: storage.SlotOf(storage.PlacementKey(u30iDB, systemBucketName, op.EncID)), DBID: ref.dbID, Op: op,
		Concern: machine.ConcernMajority, RequestID: [16]byte{0x11, 0x33, byte(kind)}, RewriteSpec: &spec,
		// Built when it runs, so a test may still hang an OnBuilt on the spec.
		Rewrite: func() ([]cluster.FieldOp, error) {
			*ran++
			rewrite, err := node.rewriteFor(context.Background(), ref.dbID, spec, op.Fields)
			if err != nil {
				return nil, err
			}
			return rewrite()
		},
	}, ran
}

// rewriteFrame is the FORWARD_REWRITE another member would send this node for req.
func rewriteFrame(t *testing.T, node *Node, req WriteRequest) (transport.Envelope, []byte) {
	t.Helper()
	req.Hop = 1
	body, err := EncodeForwardRewriteBody(req)
	if err != nil {
		t.Fatalf("encoding the frame of kind %d: %v", req.RewriteSpec.Kind, err)
	}
	return transport.Envelope{Slot: req.Slot, DBID: req.DBID, Epoch: node.topology.Committed(), StateSeq: uint64(node.raft.StateSeq())}, body
}

var rewriteAddAge = AlterChange{Add: []FieldEntry{{Name: "Age", Type: "int"}}}

const rewriteRefusedText = "%s owns the declaration or the document this statement rewrites (slot %d of database %d), and a statement that rewrites it cannot be forwarded. Nothing was written. Connect to %s and run it there"

func rewriteAnswered(builtOn uint64) func(int, transport.Message) ([]byte, error) {
	return func(int, transport.Message) ([]byte, error) {
		return EncodeForwardRewriteAnswer(WriteAnswer{Outcome: machine.OutcomeApplied, Pos: cluster.Position{Epoch: 1, Seq: 1}}, builtOn), nil
	}
}

// TestAClaimThroughANonOwnerIsStillRefused is T6's first half and the spec's section 7: a claim's
// sink is not a guarded rewrite, so it is refused as before, word for word, and nothing is sent,
// even when a careless caller hangs a spec on it.
func TestAClaimThroughANonOwnerIsStillRefused(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	s0Schema(t, node)
	owner := rewriteRig(t, node, rewriteAnswered(0))
	step, _ := rewriteStep(t, node, RewriteAlterPending, rewriteAddAge)
	for name, req := range map[string]WriteRequest{
		"a claim":             {Slot: 7, DBID: step.DBID, Op: cluster.Op{Class: cluster.OpClaim}, ClaimSink: func([][]byte) {}},
		"a claim with a spec": {Slot: 7, DBID: step.DBID, Op: cluster.Op{Class: cluster.OpClaim}, ClaimSink: func([][]byte) {}, Rewrite: step.Rewrite, RewriteSpec: step.RewriteSpec},
		"a rewrite, no spec":  {Slot: 7, DBID: step.DBID, Op: step.Op, Rewrite: step.Rewrite},
	} {
		_, err := node.forwardTo(context.Background(), rewriteOwnerName, req)
		var refusal *cluster.Error
		want := fmt.Sprintf(rewriteRefusedText, rewriteOwnerName, 7, step.DBID, rewriteOwnerName)
		if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNotOwner || refusal.Message != want {
			t.Errorf("%s through a non-owner answered %v\nwant NOT_OWNER %q", name, err, want)
		}
		var raced *racedForward
		if errors.As(err, &raced) {
			t.Errorf("%s: the refusal is marked as a raced forward, so it would be sent again", name)
		}
	}
	if rewrites, others := owner.sent(); len(rewrites) != 0 || others != 0 {
		t.Errorf("the owner was sent %d FORWARD_REWRITE and %d other frames, want none", len(rewrites), others)
	}
}

// TestARewriteBelowItsLevelIsRefusedAndSendsNothing is T6's second half and the spec's section 8:
// at cluster version 7 a member that would have to send a rewrite answers the refusal from before
// the kind existed, word for word, and sends no frame, so a build without 0x35 never receives one.
// The same request is sent once the version is finalized to 8, which is the control.
func TestARewriteBelowItsLevelIsRefusedAndSendsNothing(t *testing.T) {
	below := cluster.FeatureForwardedRewrite.Level - 1
	dir := filepath.Join(t.TempDir(), "ring")
	ru1Close(t, ru1MustOpen(t, dir, ru1Range(below, below, below), nil))
	node := ru1MustOpen(t, dir, ru1Range(below, cluster.StateLevel, below), nil)
	defer ru1Close(t, node)
	if got := node.raft.ClusterVersion(); got != below {
		t.Fatalf("the node publishes cluster version %d, want %d, the one below the forward's level", got, below)
	}
	// A reopened node refuses declaration reads until its ownership check has caught up.
	if _, err := node.CreateDatabaseRF(context.Background(), u30iDB, 1); err != nil {
		t.Fatalf("CreateDatabaseRF: %v", err)
	}
	s0Await(t, "the reopened node to create a bucket", 20*time.Second, func() bool {
		_, err := node.CreateBucket(context.Background(), u30iDB, "User", Field{Name: "Name", Type: "string"})
		return err == nil
	})
	owner := rewriteRig(t, node, rewriteAnswered(0))
	step, ran := rewriteStep(t, node, RewriteAlterPending, rewriteAddAge)

	_, err := node.forwardTo(context.Background(), rewriteOwnerName, step)
	var refusal *cluster.Error
	want := fmt.Sprintf(rewriteRefusedText, rewriteOwnerName, step.Slot, step.DBID, rewriteOwnerName)
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNotOwner || refusal.Message != want {
		t.Fatalf("a rewrite through a non-owner at cluster version %d answered %v\nwant NOT_OWNER %q", below, err, want)
	}
	if rewrites, others := owner.sent(); len(rewrites) != 0 || others != 0 {
		t.Fatalf("at cluster version %d the owner was sent %d FORWARD_REWRITE and %d other frames, want none", below, len(rewrites), others)
	}

	ru1Finalize(t, node, below, cluster.FeatureForwardedRewrite.Level)
	if _, err := node.forwardTo(context.Background(), rewriteOwnerName, step); err != nil {
		t.Fatalf("the same rewrite at cluster version %d: %v", cluster.FeatureForwardedRewrite.Level, err)
	}
	if rewrites, _ := owner.sent(); len(rewrites) != 1 {
		t.Fatalf("at cluster version %d the owner was sent %d FORWARD_REWRITE frames, want 1: the refusal above proves nothing", cluster.FeatureForwardedRewrite.Level, len(rewrites))
	}
	if *ran != 0 {
		t.Errorf("the closure ran %d times on the member that forwarded it", *ran)
	}
}

// TestABrokenForwardedRewriteIsNotSentAgain pins I4 (spec T11): the owner fails the call without
// answering it, as a connection that breaks does. The step is sent exactly once, even inside the
// resend loop every write passes through, and its error says the outcome is unknown, because the
// owner may have applied it first.
func TestABrokenForwardedRewriteIsNotSentAgain(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	s0Schema(t, node)
	owner := rewriteRig(t, node, func(int, transport.Message) ([]byte, error) {
		return nil, errors.New("the owner's disk is on fire")
	})
	step, ran := rewriteStep(t, node, RewriteDropDeclarationDelete, AlterChange{})
	_, err := resendRacedForward(context.Background(), func() (WriteAnswer, error) {
		return node.forwardTo(context.Background(), rewriteOwnerName, step)
	})
	if err == nil {
		t.Fatal("a forward whose owner never answered returned no error")
	}
	if word, tagged := outcomeOf(err); !tagged || word != WriteUnknown {
		t.Errorf("the error %v is tagged %q (tagged %v), want unknown: the owner may have applied the step", err, word, tagged)
	}
	if errors.Is(err, errDropGone) || errors.Is(err, errDropMoved) {
		t.Errorf("a broken forward came back as a guard's verdict: %v", err)
	}
	if rewrites, _ := owner.sent(); len(rewrites) != 1 {
		t.Errorf("the owner was sent the step %d times, want exactly once: a write whose outcome is unknown is never sent again by the server", len(rewrites))
	}
	if *ran != 0 {
		t.Errorf("the closure ran %d times here", *ran)
	}
}

// TestARacedForwardedRewriteIsResentWithItsRequestID pins I3 and F1 (spec T12). First case: the
// owner fences the first frame (STALE_EPOCH) and answers the second; the step is sent twice with
// one request id and succeeds, and the version the owner built on reaches the run. Second case:
// the owner answers the hop refusal because the table has moved the slot; the next pass finds
// this member is the owner and runs the closure the request still carries, once.
func TestARacedForwardedRewriteIsResentWithItsRequestID(t *testing.T) {
	t.Run("fenced_then_answered", func(t *testing.T) {
		node := s0OpenClusterNode(t, t.TempDir(), nil)
		s0Schema(t, node)
		owner := rewriteRig(t, node, func(call int, _ transport.Message) ([]byte, error) {
			if call == 1 {
				return EncodeForwardRewriteRefusal(&cluster.Error{Code: cluster.CodeStaleEpoch, Message: "the frame is from another epoch"}, WriteNotApplied), nil
			}
			return EncodeForwardRewriteAnswer(WriteAnswer{Outcome: machine.OutcomeApplied, Pos: cluster.Position{Epoch: 1, Seq: 4}}, 41), nil
		})
		step, ran := rewriteStep(t, node, RewriteAlterPending, rewriteAddAge)
		var builtOn uint64
		step.RewriteSpec.OnBuilt = func(version uint64) { builtOn = version }
		answer, err := resendRacedForward(context.Background(), func() (WriteAnswer, error) {
			return node.forwardTo(context.Background(), rewriteOwnerName, step)
		})
		if err != nil || answer.Outcome != machine.OutcomeApplied || answer.ServedBy != rewriteOwnerName {
			t.Fatalf("the step answered %+v, %v; want the owner's second answer", answer, err)
		}
		if builtOn != 41 {
			t.Errorf("the run was told the table was built on version %d, want the owner's 41", builtOn)
		}
		rewrites, _ := owner.sent()
		if len(rewrites) != 2 {
			t.Fatalf("the owner was sent the step %d times, want 2", len(rewrites))
		}
		for i, frame := range rewrites {
			sent, err := DecodeForwardRewriteBody(frame.Body)
			if err != nil {
				t.Fatalf("frame %d: %v", i+1, err)
			}
			if sent.RequestID != step.RequestID || sent.Hop != 1 {
				t.Errorf("frame %d carries request id %x at hop %d, want %x at hop 1", i+1, sent.RequestID, sent.Hop, step.RequestID)
			}
		}
		if *ran != 0 {
			t.Errorf("the closure ran %d times on the member that forwarded it", *ran)
		}
	})
	t.Run("the_slot_moved_here", func(t *testing.T) {
		node := s0OpenClusterNode(t, t.TempDir(), nil)
		s0Schema(t, node)
		owner := rewriteRig(t, node, func(int, transport.Message) ([]byte, error) {
			return EncodeForwardRewriteRefusal(&cluster.Error{Code: cluster.CodeNotOwner, Message: "this node does not own the slot and the write was already forwarded once"}, WriteUnknown), nil
		})
		step, ran := rewriteStep(t, node, RewriteAlterPending, rewriteAddAge)
		var builtOn uint64
		step.RewriteSpec.OnBuilt = func(version uint64) { builtOn = version }
		// A pass is what nodeSender.Write runs again: the table decides where the write goes. The
		// first pass's table names the other member; by the second this member owns the slot.
		passes := 0
		sender := nodeSender{node: node}
		deadline := time.Now().Add(10 * time.Second)
		answer, err := resendRacedForward(context.Background(), func() (WriteAnswer, error) {
			passes++
			if passes == 1 {
				return node.forwardTo(context.Background(), rewriteOwnerName, step)
			}
			for {
				answer, err := sender.writeHere(context.Background(), step)
				if !errors.Is(err, ErrPairBusy) || time.Now().After(deadline) {
					return answer, err
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
		if err != nil || answer.Outcome != machine.OutcomeApplied {
			t.Fatalf("the step answered %+v, %v after %d passes; want it applied here", answer, err, passes)
		}
		if rewrites, _ := owner.sent(); len(rewrites) != 1 {
			t.Errorf("the old owner was sent the step %d times, want once", len(rewrites))
		}
		if *ran != 1 {
			t.Errorf("the closure ran %d times here, want once", *ran)
		}
		if want := uint64(node.topology.Published(step.DBID)); builtOn != want {
			t.Errorf("the local closure reported version %d, want the published %d", builtOn, want)
		}
	})
}

// rewriteServeRetrying serves a frame on node, again while the pair is busy with the first
// reconcile pass of the new database.
func rewriteServeRetrying(t *testing.T, node *Node, env transport.Envelope, body []byte, kind RewriteKind) (WriteAnswer, uint64, error) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		reply, err := node.serveForwardRewrite(context.Background(), env, body)
		if err != nil {
			return WriteAnswer{}, 0, fmt.Errorf("transport: %w", err)
		}
		if reply.Env.Kind != transport.KindForwardRewriteReply {
			t.Fatalf("the reply is kind 0x%02x, want FORWARD_REWRITE_REPLY", reply.Env.Kind)
		}
		answer, builtOn, err := DecodeForwardRewriteReply(reply.Body, kind)
		if err == nil || !strings.Contains(err.Error(), "retry in a moment") || time.Now().After(deadline) {
			return answer, builtOn, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestEveryRewriteKindRefusesAFrameThatDoesNotMatchIt is M3 (spec T8): the owner runs the guard it
// builds from the spec over whatever the frame names, so a frame that is not the one the spec
// sends is refused before anything runs. Each case changes one thing in a frame that would be
// served; the declaration is read back unchanged at the end, and one whole frame is then served,
// so the refusals are not a handler that refuses everything.
func TestEveryRewriteKindRefusesAFrameThatDoesNotMatchIt(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	dbID := s0Schema(t, node)
	before, _, found, err := node.fetcher.Read(context.Background(), dbID, "User")
	if err != nil || !found {
		t.Fatalf("reading the declaration: found %v, %v", found, err)
	}
	otherName, err := store.EncodeComponent("Other")
	if err != nil {
		t.Fatal(err)
	}
	type mismatch struct {
		name  string
		kinds []RewriteKind
		edit  func(req *WriteRequest, env *transport.Envelope)
	}
	otherClass := func(req *WriteRequest, _ *transport.Envelope) {
		if req.Op.Class == cluster.OpDelete {
			// A delete carries no fields, so the other class here is one that does.
			req.Op.Class, req.Op.Fields = cluster.OpUpdate, rewritePlaceholder(RewriteDropSwept)
			return
		}
		req.Op.Class, req.Op.Fields, req.Op.IDValue = cluster.OpDelete, nil, nil
	}
	cases := []mismatch{
		{"the wrong class", rewriteKinds, otherClass},
		{"the wrong key", rewriteKinds, func(req *WriteRequest, _ *transport.Envelope) { req.Op.EncID = otherName }},
		{"the wrong slot", rewriteKinds, func(_ *WriteRequest, env *transport.Envelope) { env.Slot = (env.Slot + 1) % 8192 }},
		{"another bucket", rewriteKinds, func(req *WriteRequest, _ *transport.Envelope) { req.Op.BucketID = before.BucketID }},
		// A delete carries no id value at all (the operation codec refuses one), so only the upsert has this case.
		{"an id value that is not the bucket's", []RewriteKind{RewriteDropReverseUpsert}, func(req *WriteRequest, _ *transport.Envelope) {
			req.Op.IDValue = bucketIDValue(req.RewriteSpec.BucketID + 1)
		}},
		{"a stray field beside the bitmap", []RewriteKind{RewriteDropSwept}, func(req *WriteRequest, _ *transport.Envelope) {
			req.Op.Fields = append(req.Op.Fields, cluster.FieldOp{FieldID: createFieldState, OpCode: cluster.UpdateSet, Value: stringValue(machine.StateActive)})
		}},
		{"a field that is not the bitmap", []RewriteKind{RewriteDropSwept}, func(req *WriteRequest, _ *transport.Envelope) {
			req.Op.Fields[0].FieldID = createFieldState
		}},
		{"a bitmap one byte short", []RewriteKind{RewriteDropSwept}, func(req *WriteRequest, _ *transport.Envelope) {
			req.Op.Fields[0].Value = append([]byte{0x05, 0xFF, 3, 0, 0, 0}, make([]byte, store.SweptBytes-1)...)
		}},
		{"a bitmap one byte long", []RewriteKind{RewriteDropSwept}, func(req *WriteRequest, _ *transport.Envelope) {
			req.Op.Fields[0].Value = append([]byte{0x05, 1, 4, 0, 0, 0}, make([]byte, store.SweptBytes+1)...)
		}},
		{"a placeholder with a field missing", []RewriteKind{RewriteDropMarker, RewriteAlterPending}, func(req *WriteRequest, _ *transport.Envelope) {
			req.Op.Fields = req.Op.Fields[:len(req.Op.Fields)-1]
		}},
		{"a placeholder with a field added", []RewriteKind{RewriteDropMarker, RewriteAlterPending}, func(req *WriteRequest, _ *transport.Envelope) {
			req.Op.Fields = append(req.Op.Fields, cluster.FieldOp{FieldID: declFieldSwept, OpCode: cluster.UpdateSet})
		}},
		{"a placeholder that carries a value", []RewriteKind{RewriteDropMarker, RewriteAlterPending, RewriteDropReverseUpsert}, func(req *WriteRequest, _ *transport.Envelope) {
			req.Op.Fields[1].Value = stringValue(machine.StateActive)
		}},
	}
	for _, tc := range cases {
		for _, kind := range tc.kinds {
			change := AlterChange{}
			if kind == RewriteAlterPending {
				change = rewriteAddAge
			}
			req, _ := rewriteStep(t, node, kind, change)
			req.Op.Fields = append([]cluster.FieldOp(nil), req.Op.Fields...)
			env, _ := rewriteFrame(t, node, req)
			tc.edit(&req, &env)
			_, body := rewriteFrame(t, node, req)
			reply, err := node.serveForwardRewrite(context.Background(), env, body)
			if err == nil {
				t.Errorf("kind %d, %s: the frame was served (reply %x), want it refused before anything ran", kind, tc.name, reply.Body)
				continue
			}
			var coded *cluster.Error
			if errors.As(err, &coded) || !errors.Is(err, errPeerBody) {
				t.Errorf("kind %d, %s: refused with %v, want a peer refusal of the frame", kind, tc.name, err)
			}
		}
	}
	after, _, found, err := node.fetcher.Read(context.Background(), dbID, "User")
	if err != nil || !found {
		t.Fatalf("reading the declaration after the refusals: found %v, %v", found, err)
	}
	if after.State != before.State || after.Version != before.Version || after.Pending != nil || len(after.Fields.Entries) != len(before.Fields.Entries) {
		t.Fatalf("a refused frame changed the declaration: %+v, was %+v", after, before)
	}

	whole, _ := rewriteStep(t, node, RewriteAlterPending, rewriteAddAge)
	env, body := rewriteFrame(t, node, whole)
	answer, builtOn, err := rewriteServeRetrying(t, node, env, body, RewriteAlterPending)
	if err != nil || answer.Outcome != machine.OutcomeApplied {
		t.Fatalf("the frame the spec sends was answered %+v, %v; want it applied", answer, err)
	}
	if want := uint64(node.topology.Published(dbID)); builtOn != want {
		t.Errorf("the owner says it built the table on version %d, want the published %d", builtOn, want)
	}
	pending, _, _, err := node.fetcher.Read(context.Background(), dbID, "User")
	if err != nil || pending.Pending == nil {
		t.Fatalf("the served alter left no pending table (%v)", err)
	}
}

// TestARefusalThroughANonOwnerSaysWhatTheOwnerSays is G1's outcome word (spec T10, review F-2): a
// step the owner's guard refuses reads the same whichever member was dialled. The step is an
// alter's declaration write that changes a declared field's type, sent alone: a whole alter plans
// on the dialled member first and would refuse there, before any write. Dialled at the owner, the
// write path returns the guard's refusal; through another member, the owner's reply carries it and
// the forwarder decodes it. Both must be the same code and words, and both not_applied.
func TestARefusalThroughANonOwnerSaysWhatTheOwnerSays(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	s0Schema(t, node)
	retype := AlterChange{Add: []FieldEntry{{Name: "Name", Type: "int"}}}

	local, ran := rewriteStep(t, node, RewriteAlterPending, retype)
	_, atOwner := nodeSender{node: node}.Write(context.Background(), local)
	if *ran == 0 {
		t.Fatalf("the guard never ran at the owner (the write answered %v): the test compares nothing", atOwner)
	}
	forwarded, _ := rewriteStep(t, node, RewriteAlterPending, retype)
	env, body := rewriteFrame(t, node, forwarded)
	reply, err := node.serveForwardRewrite(context.Background(), env, body)
	if err != nil {
		t.Fatalf("the owner answered the frame with a transport error, not a reply: %v", err)
	}
	_, _, throughAnother := DecodeForwardRewriteReply(reply.Body, RewriteAlterPending)

	var here, there *cluster.Error
	if !errors.As(atOwner, &here) || !errors.As(throughAnother, &there) {
		t.Fatalf("at the owner: %v\nthrough another member: %v\nwant a coded refusal both times", atOwner, throughAnother)
	}
	if here.Code != cluster.CodeInvalidArgument || here.Code != there.Code || here.Message != there.Message {
		t.Errorf("at the owner:           %s %q\nthrough another member: %s %q\nwant the same INVALID_ARGUMENT refusal", here.Code, here.Message, there.Code, there.Message)
	}
	for where, refusal := range map[string]error{"at the owner": atOwner, "through another member": throughAnother} {
		if word, tagged := WriteOutcomeOf(refusal); !tagged || word != WriteNotApplied {
			t.Errorf("%s the refusal is tagged %q (tagged %v), want not_applied: the guard ran before any position was taken", where, word, tagged)
		}
	}
	if !bytes.Contains([]byte(there.Message), []byte("declared type never changes")) {
		t.Errorf("the refusal %q is not the guard's own", there.Message)
	}
}

// TestAForwardedStepCarriesItsGuardsVerdict pins the two verdicts of a drop's guard across the
// forward (I1): a run reads "gone" as another run having finished, and "moved" as a declaration
// that is not this bucket's dropping one, and it treats them differently (a foreground drop that
// meets "moved" reports that the bucket was not dropped by it). The owner is sent the declaration
// delete of a name that has no declaration, then of an active bucket; the forwarder must read the
// same sentinel the guard returned, each time, and the active bucket must still be there.
func TestAForwardedStepCarriesItsGuardsVerdict(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	dbID := s0Schema(t, node)
	active, _ := rewriteStep(t, node, RewriteDropDeclarationDelete, AlterChange{})
	missing := active
	spec := RewriteSpec{Kind: RewriteDropDeclarationDelete, BucketID: active.RewriteSpec.BucketID + 1, Name: "Ghost"}
	op, err := rewriteOp(spec, node.topology.Published(dbID))
	if err != nil {
		t.Fatal(err)
	}
	missing.RewriteSpec, missing.Op = &spec, op
	missing.Slot = storage.SlotOf(storage.PlacementKey(u30iDB, systemBucketName, op.EncID))
	for _, tc := range []struct {
		what string
		req  WriteRequest
		want error
	}{
		{"a name that has no declaration", missing, errDropGone},
		{"a bucket that is not dropping", active, errDropMoved},
	} {
		env, body := rewriteFrame(t, node, tc.req)
		_, _, err := rewriteServeRetrying(t, node, env, body, RewriteDropDeclarationDelete)
		if !errors.Is(err, tc.want) {
			t.Errorf("the declaration delete of %s came back as %v, want %v", tc.what, err, tc.want)
		}
	}
	if _, _, found, err := node.fetcher.Read(context.Background(), dbID, "User"); err != nil || !found {
		t.Fatalf("the active bucket's declaration after a refused delete: found %v, %v", found, err)
	}
}
