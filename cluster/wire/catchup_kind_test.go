package wire

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// kindLink serves each catch-up from a source replicator and records the kind each request named, as
// the Link sees it, after the replicator's cluster-version gate.
type kindLink struct {
	*u32Link
	mu    sync.Mutex
	kinds []CatchUpKind
}

func (l *kindLink) CatchUp(ctx context.Context, source string, req CatchUpRequest) (CatchUpChunk, error) {
	l.mu.Lock()
	l.kinds = append(l.kinds, req.Kind)
	l.mu.Unlock()
	return l.u32Link.CatchUp(ctx, source, req)
}

func (l *kindLink) sent() []CatchUpKind {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]CatchUpKind(nil), l.kinds...)
}

// TestEachCatchUpCallerNamesItsKind (BUG-1027): at cluster version 8 the copy queue's entry point
// sends the copy kind and the handoff's and the seed's closing round send the short kind; below it,
// and with no version source at all, every request is the unstated form.
// [BREAK: askCatchUp keeps the kind below version 8] [BREAK: CatchUpKnowing sends copy]
func TestEachCatchUpCallerNamesItsKind(t *testing.T) {
	versions := map[string]func() uint8{
		"version 8":       func() uint8 { return cluster.FeatureCatchUpKind.Level },
		"version 7":       func() uint8 { return cluster.FeatureCatchUpKind.Level - 1 },
		"no version func": nil,
	}
	for name, version := range versions {
		t.Run(name, func(t *testing.T) {
			wantKind := func(k CatchUpKind) CatchUpKind {
				if version != nil && version() >= cluster.FeatureCatchUpKind.Level {
					return k
				}
				return CatchUpKindUnstated
			}
			source := newU32Node(t, "source", nil)
			source.ownRun(u32Epoch, 1, 3)
			source.copies = []string{"copy"}
			var link *kindLink
			copyNode := newU32Node(t, "copy", func(cfg *ReplicatorConfig) {
				link = &kindLink{u32Link: newU32Link()}
				cfg.Link = link
				cfg.ClusterVersion = version
			})
			link.source, link.owner = source.rep, source.rep
			copyNode.sourceID, copyNode.ownerID = source.id, source.id

			asked := func(label string, want CatchUpKind, run func() error) {
				t.Helper()
				before := len(link.sent())
				if err := run(); err != nil {
					t.Fatalf("%s: %v", label, err)
				}
				got := link.sent()[before:]
				if len(got) == 0 {
					t.Fatalf("%s sent no CATCHUP_REQ", label)
				}
				for _, kind := range got {
					if kind != wantKind(want) {
						t.Errorf("%s named kind %d, want %d", label, kind, wantKind(want))
					}
				}
			}
			asked("CatchUpAsCopyFrom", CatchUpKindCopy, func() error {
				_, err := copyNode.rep.CatchUpAsCopyFrom(context.Background(), u32Slot, u32DB)
				return err
			})
			asked("CatchUpInto", CatchUpKindShort, func() error {
				_, err := copyNode.rep.CatchUpInto(context.Background(), CatchUpIntoRequest{
					Slot: u32Slot, DB: u32DB, From: u32Pos(u32Epoch, 1), Source: "source", Kind: CatchUpKindShort,
					Sink: func(PairRecord) error { return nil },
				})
				return err
			})
			// The handoff's catch-up runs on the node that becomes the owner.
			copyNode.ownerID = copyNode.id
			asked("CatchUpKnowing", CatchUpKindShort, func() error {
				return copyNode.rep.CatchUpKnowing(context.Background(), u32Slot, u32DB, nil)
			})
		})
	}
}

// TestTheSeedsClosingRoundNamesTheShortKind (BUG-1027): the Puller's catch-up is the seed's closing
// round, which the source reads for no longer than linkCallTimeout, so it names the short kind.
// [BREAK: Puller.catchUp leaves the kind out]
func TestTheSeedsClosingRoundNamesTheShortKind(t *testing.T) {
	source := newU32Node(t, "source", nil)
	source.ownRun(u32Epoch, 1, 3)
	var link *kindLink
	copyNode := newU32Node(t, "copy", func(cfg *ReplicatorConfig) {
		link = &kindLink{u32Link: newU32Link()}
		cfg.Link = link
		cfg.ClusterVersion = func() uint8 { return cluster.FeatureCatchUpKind.Level }
	})
	link.source, link.owner = source.rep, source.rep
	puller := &Puller{cfg: PullerConfig{Replicator: copyNode.rep}}
	if _, err := puller.catchUp(context.Background(), reconcileKey{u32Slot, u32DB}, "source", u32Pos(u32Epoch, 4), &drainRun{}); err != nil { // nothing is left to stage, so the sink never runs
		t.Fatalf("the closing round: %v", err)
	}
	if got := link.sent(); len(got) == 0 || got[0] != CatchUpKindShort {
		t.Fatalf("the seed's closing round named kinds %v, want the short kind (%d)", got, CatchUpKindShort)
	}
}

// kindRecorder is a Link that records each CATCHUP_REQ a real node's replicator hands it, as the
// encoder would see it, and fails the call so nothing is dialled.
type kindRecorder struct {
	mu     sync.Mutex
	bodies [][]byte
}

func (l *kindRecorder) Write(context.Context, string, WriteFrame) error { return nil }
func (l *kindRecorder) Ack(context.Context, string, WriteAck) error     { return nil }
func (l *kindRecorder) CatchUp(_ context.Context, _ string, req CatchUpRequest) (CatchUpChunk, error) {
	l.mu.Lock()
	l.bodies = append(l.bodies, EncodeCatchUpReqBody(req))
	l.mu.Unlock()
	return CatchUpChunk{}, errors.New("recorded, not dialled")
}

// TestARealNodeSendsTheCatchUpKindOnlyAtItsLevel (BUG-1027): the node wires ClusterVersion into its
// replicator, so a copy-queue request is 25 bytes ending in kind 1 once the cluster is at version 8
// and the old 24 bytes at version 7. [BREAK: Node.peers leaves ClusterVersion out of the config]
func TestARealNodeSendsTheCatchUpKindOnlyAtItsLevel(t *testing.T) {
	below := cluster.FeatureCatchUpKind.Level - 1
	dir := filepath.Join(t.TempDir(), "ring")
	ru1Close(t, ru1MustOpen(t, dir, ru1Range(below, below, below), nil))
	node := ru1MustOpen(t, dir, ru1Range(below, cluster.StateLevel, below), nil)
	defer ru1Close(t, node)
	rec := &kindRecorder{}
	node.cl.repl.cfg.Link = rec
	ask := func() []byte {
		t.Helper()
		before := len(rec.bodies)
		req := CatchUpRequest{Slot: 1, DB: 1, Node: node.cfg.NodeID, Kind: CatchUpKindCopy}
		if _, err := node.cl.repl.askCatchUp(context.Background(), "other", req); err == nil {
			t.Fatal("the recording link answered")
		}
		if len(rec.bodies) != before+1 {
			t.Fatalf("the replicator sent %d requests, want 1", len(rec.bodies)-before)
		}
		return rec.bodies[before]
	}
	if body := ask(); len(body) != 24 {
		t.Fatalf("at cluster version %d the request is %d bytes, want the 24-byte form", below, len(body))
	}
	ru1Finalize(t, node, below, cluster.FeatureCatchUpKind.Level)
	if body := ask(); len(body) != 25 || body[24] != byte(CatchUpKindCopy) {
		t.Fatalf("at cluster version %d the request is %d bytes %v, want 25 ending in kind %d", cluster.FeatureCatchUpKind.Level, len(body), body, CatchUpKindCopy)
	}
}

// TestTheExportedCatchUpNamesTheShortKind pins Replicator.CatchUp, whose only callers are tests: it
// has no long-waiting caller, so it must never leave a long read behind. [BREAK: CatchUp sets copy]
func TestTheExportedCatchUpNamesTheShortKind(t *testing.T) {
	source := newU32Node(t, "source", nil)
	source.ownRun(u32Epoch, 1, 3)
	source.copies = []string{"copy"}
	var link *kindLink
	copyNode := newU32Node(t, "copy", func(cfg *ReplicatorConfig) {
		link = &kindLink{u32Link: newU32Link()}
		cfg.Link = link
		cfg.ClusterVersion = func() uint8 { return cluster.FeatureCatchUpKind.Level }
	})
	link.source, link.owner = source.rep, source.rep
	copyNode.sourceID, copyNode.ownerID = source.id, source.id
	if err := copyNode.rep.CatchUp(context.Background(), u32Slot, u32DB, u32Pos(0, 1), 1); err != nil {
		t.Fatalf("CatchUp: %v", err)
	}
	if got := link.sent(); len(got) == 0 || got[0] != CatchUpKindShort {
		t.Fatalf("CatchUp named kinds %v, want the short kind (%d)", got, CatchUpKindShort)
	}
}
