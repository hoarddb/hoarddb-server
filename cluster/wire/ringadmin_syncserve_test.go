package wire

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestSyncDatabaseNeedsWriteOnTheDatabase is T20: sync_database is authorized as a
// keyed write (cluster.OpInsert) on the database, asked once for any database and once for the named one, and a
// refusal reaches no member: the fan-out is never started.
// Against: authorizing as an admin class, skipping the database-scoped ask, and fanning out before the ask.
func TestSyncDatabaseNeedsWriteOnTheDatabase(t *testing.T) {
	for _, req := range []RingAdminRequest{
		{Cmd: AdminSyncDatabase, Database: u30iDB},
	} {
		t.Run(req.Cmd, func(t *testing.T) {
			node, _ := u63Fresh(t)
			var fanouts atomic.Int64
			node.syncLogs = func(context.Context, string, uint64) (int, error) { fanouts.Add(1); return 1, nil }
			gate := &t6Gate{deny: true}
			refusal := u66Refusal(t, t6Serve(t, node, gate, req), cluster.CodePermissionDenied)
			if len(gate.asked) == 0 || gate.asked[0] != (RingAccess{Class: cluster.OpInsert}) {
				t.Fatalf("%s asked %+v first, want the class-only ask of cluster.OpInsert", req.Cmd, gate.asked)
			}
			if refusal.Message == "" || fanouts.Load() != 0 {
				t.Errorf("%s was refused with %q and ran %d fan-outs, want a refusal and none", req.Cmd, refusal.Message, fanouts.Load())
			}
			gate = &t6Gate{}
			reply := u75Reply(t, t6Serve(t, node, gate, req))
			if len(gate.asked) != 2 || gate.asked[1] != (RingAccess{Database: u30iDB, Class: cluster.OpInsert}) {
				t.Errorf("%s asked %+v, want a class-only ask and one of cluster.OpInsert on %q", req.Cmd, gate.asked, u30iDB)
			}
			if reply.SyncedNodes != 1 || fanouts.Load() != 1 {
				t.Errorf("%s answered %+v after %d fan-outs, want synced_nodes 1 after one", req.Cmd, reply, fanouts.Load())
			}
		})
	}
	node, _ := u63Fresh(t)
	refusal := u66Refusal(t, t6Serve(t, node, &t6Gate{}, RingAdminRequest{Cmd: AdminSyncDatabase, Database: "absent"}), cluster.CodeNotFound)
	if refusal.Message == "" {
		t.Error("sync_database of a database that does not exist answered no text")
	}
}

// TestAlterToDurableConfirmsTheBufferedWindowBeforeItAnswers is T8, the first half of spec 5.3's argument: writes
// acknowledged while the database was buffered are not on disk (the flusher never ticks here), the alter
// commits the row and only then makes the log durable, and the log is durable through every entry when it
// answers. A repeat of the alter commits nothing and still confirms the log, so one refused UNAVAILABLE is
// finished by running it again.
// Against: an alter that commits and answers without the sync, one that skips the sync when the row is already
// durable, and one that syncs before it commits.
func TestAlterToDurableConfirmsTheBufferedWindowBeforeItAnswers(t *testing.T) {
	rig := openBufferedPowerCutRig(t, 0)
	ctx := context.Background()
	for i := range 3 {
		if _, err := rig.node.Insert(ctx, powerCutDB, "Box", bson.D{{Key: "_id_", Value: rig.ids("alter", i)}, {Key: "Data", Value: "x"}}); err != nil {
			t.Fatal(err)
		}
	}
	if synced, last := rig.node.wal.SyncedSequence(), rig.node.wal.LastSequence(); synced >= last {
		t.Fatalf("SCENARIO NOT REACHED: the log is synced through %d of %d, so no write was waiting for the alter", synced, last)
	}
	result, err := rig.node.AlterDatabaseDurability(ctx, powerCutDB)
	if err != nil {
		t.Fatalf("the alter to durable: %v", err)
	}
	if synced, last := rig.node.wal.SyncedSequence(), rig.node.wal.LastSequence(); synced < last {
		t.Fatalf("the alter answered with the log synced through %d of %d: acknowledged writes are not durable", synced, last)
	}
	if !result.Changed || result.SyncedNodes != 1 {
		t.Errorf("the alter answered %+v, want a change confirmed on 1 node", result)
	}
	row, _ := rig.node.topology.Database(uint64(result.DatabaseID))
	if row.Buffered {
		t.Error("the committed row is still buffered after the alter answered")
	}

	// The repeat: nothing to commit, and the fan-out still runs.
	var fanouts atomic.Int64
	rig.node.syncLogs = func(context.Context, string, uint64) (int, error) {
		fanouts.Add(1)
		return 0, &cluster.Error{Code: cluster.CodeUnavailable, Message: "n2 is down"}
	}
	before := rig.node.RaftLastIndex()
	_, err = rig.node.AlterDatabaseDurability(ctx, powerCutDB)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable || fanouts.Load() != 1 {
		t.Fatalf("a repeat with a member down: err %v after %d fan-outs, want UNAVAILABLE after one", err, fanouts.Load())
	}
	if rig.node.RaftLastIndex() != before {
		t.Error("a repeat of an alter of a durable database appended to the Raft log")
	}
	rig.node.syncLogs = nil
	if again, err := rig.node.AlterDatabaseDurability(ctx, powerCutDB); err != nil || again.Changed || again.SyncedNodes != 1 {
		t.Errorf("the repeat that finishes: %+v, %v, want unchanged and confirmed on 1 node", again, err)
	}

	missing := u66Refusal(t, t6Serve(t, rig.node, &t6Gate{}, RingAdminRequest{Cmd: AdminAlterDatabase, Database: "absent", Durability: "durable"}), cluster.CodeNotFound)
	if missing.Message == "" {
		t.Error("an alter of a database that does not exist answered no text")
	}
}

// TestAWriteAfterTheAlterIsDurableBeforeItIsAnswered is T8's second half: a write that reads the row after the
// alter takes the durable path, so the log is synced through it when it is answered, with no flusher tick.
// (One node cannot lag; the claim about a member that applies the alter late rests on LOG_SYNC waiting for the
// sender's state seq, which TestLogSyncWaitsForTheSendersStateSeq holds.)
// Against: a write path that keeps the buffered choice after the row changed.
func TestAWriteAfterTheAlterIsDurableBeforeItIsAnswered(t *testing.T) {
	rig := openBufferedPowerCutRig(t, 0)
	ctx := context.Background()
	if _, err := rig.node.AlterDatabaseDurability(ctx, powerCutDB); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.node.Insert(ctx, powerCutDB, "Box", bson.D{{Key: "_id_", Value: rig.ids("after", 0)}, {Key: "Data", Value: "x"}}); err != nil {
		t.Fatal(err)
	}
	if synced, last := rig.node.wal.SyncedSequence(), rig.node.wal.LastSequence(); synced < last {
		t.Fatalf("a write after the alter was answered with the log synced through %d of %d", synced, last)
	}
}

// classGate admits only the classes it lists, as a session holding one role does: a writer holds cluster.OpInsert,
// a db-manager holds RingClassAlterBucket as well.
type classGate struct {
	allowed map[RingClass]bool
	asked   []RingAccess
}

func (g *classGate) Authorize(_ context.Context, access RingAccess) error {
	g.asked = append(g.asked, access)
	if !g.allowed[access.Class] {
		return errU70NoGrant
	}
	return nil
}

// TestAlterToDurableNeedsTheDatabaseManagerNotAWriter: a session that may write to the database gets
// PERMISSION_DENIED on the alter to durable and still runs sync_database; the db-manager level, asked once for
// any database and once for the named one, runs the alter.
// Against: authorizing the alter as a keyed write, and asking only the class-only question.
func TestAlterToDurableNeedsTheDatabaseManagerNotAWriter(t *testing.T) {
	node, _ := u63Fresh(t)
	var fanouts atomic.Int64
	node.syncLogs = func(context.Context, string, uint64) (int, error) { fanouts.Add(1); return 1, nil }
	alter := RingAdminRequest{Cmd: AdminAlterDatabase, Database: u30iDB, Durability: "durable"}
	sync := RingAdminRequest{Cmd: AdminSyncDatabase, Database: u30iDB}

	writer := &classGate{allowed: map[RingClass]bool{cluster.OpInsert: true}}
	refusal := u66Refusal(t, t6Serve(t, node, writer, alter), cluster.CodePermissionDenied)
	if !strings.Contains(refusal.Message, "db-manager") || fanouts.Load() != 0 {
		t.Errorf("a writer's alter was refused with %q after %d fan-outs, want a refusal naming db-manager and none", refusal.Message, fanouts.Load())
	}
	if reply := u75Reply(t, t6Serve(t, node, writer, sync)); reply.SyncedNodes != 1 {
		t.Errorf("a writer's sync_database answered %+v, want synced_nodes 1", reply)
	}

	manager := &classGate{allowed: map[RingClass]bool{cluster.OpInsert: true, RingClassAlterBucket: true}}
	if reply := u75Reply(t, t6Serve(t, node, manager, alter)); reply.SyncedNodes != 1 {
		t.Errorf("a db-manager's alter answered %+v, want synced_nodes 1", reply)
	}
	want := []RingAccess{{Class: RingClassAlterBucket}, {Database: u30iDB, Class: RingClassAlterBucket}}
	if !slices.Equal(manager.asked, want) {
		t.Errorf("the alter asked %+v, want %+v", manager.asked, want)
	}
}

// TestAnAlterToDurableDoesNotHoldTheCreateLockWhileItWaitsForAMember: the fan-out waits on a member that is
// down, and a create_database on the same node is answered meanwhile. The wait is a seam that blocks, not 30 s.
// Against: holding adminMu across the fan-out.
func TestAnAlterToDurableDoesNotHoldTheCreateLockWhileItWaitsForAMember(t *testing.T) {
	rig := openBufferedPowerCutRig(t, 0)
	waiting, release := make(chan struct{}), make(chan struct{})
	rig.node.syncLogs = func(context.Context, string, uint64) (int, error) {
		close(waiting)
		<-release
		return 0, &cluster.Error{Code: cluster.CodeUnavailable, Message: "n2 is down"}
	}
	handler, err := NewRingHandler(rig.node, u66AuthNext, &t6Gate{})
	if err != nil {
		t.Fatal(err)
	}
	serve := func(request RingAdminRequest) *transport.Frame {
		body, err := EncodeRingAdmin(request)
		if err != nil {
			t.Error(err)
			return nil
		}
		frame, err := handler(context.Background(), transport.NewFrameWithID(transport.OpRingAdmin, u66ID(), body))
		if err != nil {
			t.Error(err)
		}
		return frame
	}
	altered := make(chan *transport.Frame, 1)
	go func() {
		altered <- serve(RingAdminRequest{Cmd: AdminAlterDatabase, Database: powerCutDB, Durability: "durable"})
	}()
	<-waiting
	created := make(chan *transport.Frame, 1)
	go func() { created <- serve(RingAdminRequest{Cmd: AdminCreateDatabase, Name: "other"}) }()
	select {
	case frame := <-created:
		if frame == nil || frame.Opcode != transport.OpRingReply {
			t.Errorf("the create answered %+v, want a reply", frame)
		}
	case <-time.After(10 * time.Second):
		t.Error("a create_database waited behind an alter whose fan-out was waiting on a member")
	}
	close(release)
	u66Refusal(t, <-altered, cluster.CodeUnavailable)
}

// TestAClosedLogIsNotAFailedFsync: a node that is stopping answers a log sync with its log closed, which is
// neither R11 nor a poisoned buffered window.
// Against: reporting every SyncThrough error as a failed fsync.
func TestAClosedLogIsNotAFailedFsync(t *testing.T) {
	rig := openBufferedPowerCutRig(t, 0)
	ctx := context.Background()
	if _, err := rig.node.Insert(ctx, powerCutDB, "Box", bson.D{{Key: "_id_", Value: rig.ids("closed", 0)}, {Key: "Data", Value: "x"}}); err != nil {
		t.Fatal(err)
	}
	if err := rig.node.wal.Close(); err != nil {
		t.Fatal(err)
	}
	err := rig.node.syncOwnLog()
	var failed *logFailure
	if err == nil || errors.As(err, &failed) {
		t.Fatalf("syncing a closed log gave %v, want an error that is not a failed fsync", err)
	}
	rig.node.buffered.mu.Lock()
	poisoned := rig.node.buffered.poisoned
	rig.node.buffered.mu.Unlock()
	if poisoned {
		t.Error("a closed log poisoned the buffered window")
	}
}
