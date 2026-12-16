package wire_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// BUG-1181 review finding F2: the owner guard (alterRun.rewrite answers errAlterMoved over a pending
// table above its published version) is safe only if a new owner's declaration holds every earlier
// acknowledged pending write before it builds. These tests overlap two alters of one bucket with an
// owner change, an owner restart and a leader change, and ask that no acknowledged field is lost
// or relabelled on any member.

// bug1181Disturbance is what happens to the ring while the second alter is running.
type bug1181Disturbance struct {
	name string
	// via names the member the second alter is dialled at, a survivor of the disturbance.
	via func(rig bug1180Rig) string
	// down names the member that is not running once run returned, "" when none.
	down func(rig bug1180Rig) string
	// run changes the ring and calls startSecond once, at the moment the second alter should begin.
	run func(t *testing.T, rig bug1180Rig, startSecond func())
}

// bug1181AlterUntilInForce repeats the alter of field through node until it is acknowledged, or is
// found in force on node after a refusal (a refusal after a committed step says the statement may
// have taken effect).
func bug1181AlterUntilInForce(rig bug1180Rig, node *wire.Node, field string) error {
	var last error
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(300 * time.Millisecond) {
		attempt, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		last = rig.addField(attempt, node, field)
		cancel()
		if last == nil {
			return nil
		}
		if table, err := node.TableForTest(context.Background(), bug1180DB, rig.bucket); err == nil && bug1181ID(table, field) != 0 {
			return nil
		}
	}
	return fmt.Errorf("the alter adding %s never succeeded: %w", field, last)
}

// bug1181AssertEveryMember waits until every running member serves a table with each field, then
// asserts the fields keep one distinct id each, the same on every member.
func bug1181AssertEveryMember(t *testing.T, rig bug1180Rig, fields ...string) {
	t.Helper()
	c, ctx := rig.c, context.Background()
	var lastMissing string
	var served map[string]machine.FieldTable
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		lastMissing, served = "", map[string]machine.FieldTable{}
		for _, id := range c.Running() {
			table, err := c.Node(id).TableForTest(ctx, bug1180DB, rig.bucket)
			if err != nil {
				lastMissing = id + ": " + err.Error()
				continue
			}
			served[id] = table
			for _, field := range fields {
				if bug1181ID(table, field) == 0 {
					lastMissing = field + " on " + id
				}
			}
		}
		if lastMissing == "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("an acknowledged field is missing from the table in force (%s): %+v", lastMissing, served)
		}
	}
	ids := map[string]uint16{}
	for id, table := range served {
		named := map[uint16]string{}
		for _, entry := range table.Entries {
			if other, taken := named[entry.ID]; taken {
				t.Fatalf("on %s fields %q and %q share field id %d: %+v", id, other, entry.Name, entry.ID, table.Entries)
			}
			named[entry.ID] = entry.Name
			if known, seen := ids[entry.Name]; seen && known != entry.ID {
				t.Fatalf("field %q has id %d on %s and id %d on another member", entry.Name, entry.ID, id, known)
			}
			ids[entry.Name] = entry.ID
		}
	}
}

func bug1181AwaitDown(t *testing.T, rig bug1180Rig, watcher, member string) {
	t.Helper()
	bug1180WaitMember(t, rig.c, watcher, member, cluster.MemberDown)
	rig.c.AwaitLeader(30 * time.Second)
}

var bug1181Disturbances = []bug1181Disturbance{
	{
		name: "owner killed: the declaration moves to another member",
		via:  func(rig bug1180Rig) string { return rig.coordinator },
		down: func(rig bug1180Rig) string { return rig.owner },
		run: func(t *testing.T, rig bug1180Rig, startSecond func()) {
			startSecond()
			rig.c.Kill(rig.owner)
			bug1181AwaitDown(t, rig, rig.coordinator, rig.owner)
		},
	},
	{
		name: "owner restarted: the second alter is dialled at it as it returns",
		via:  func(rig bug1180Rig) string { return rig.owner },
		down: func(rig bug1180Rig) string { return "" },
		run: func(t *testing.T, rig bug1180Rig, startSecond func()) {
			rig.c.Kill(rig.owner)
			bug1181AwaitDown(t, rig, rig.coordinator, rig.owner)
			rig.c.Restart(rig.owner)
			startSecond()
		},
	},
	{
		name: "leader killed: another member wins the election",
		via:  func(rig bug1180Rig) string { return rig.owner },
		down: func(rig bug1180Rig) string { return rig.leaderID },
		run: func(t *testing.T, rig bug1180Rig, startSecond func()) {
			startSecond()
			rig.c.Kill(rig.leaderID)
			bug1181AwaitDown(t, rig, rig.coordinator, rig.leaderID)
		},
	},
	{
		name: "leader stopped: it hands leadership over first",
		via:  func(rig bug1180Rig) string { return rig.owner },
		down: func(rig bug1180Rig) string { return rig.leaderID },
		run: func(t *testing.T, rig bug1180Rig, startSecond func()) {
			startSecond()
			rig.c.Stop(rig.leaderID)
			bug1181AwaitDown(t, rig, rig.coordinator, rig.leaderID)
		},
	},
}

// Two alters of one bucket with the ring changing between them, the first acknowledged and the
// second started as the change happens. Before the second runs, the first's pending table is
// acknowledged (the bump committed) or orphaned (its coordinator died before the bump).
func TestBug1181OverlappingAltersAcrossARingChange(t *testing.T) {
	for _, disturbance := range bug1181Disturbances {
		for _, orphaned := range []bool{false, true} {
			name := disturbance.name + ", first alter acknowledged"
			if orphaned {
				name = disturbance.name + ", first alter died before its bump"
			}
			t.Run(name, func(t *testing.T) {
				rig := newBug1180Rig(t)
				if orphaned {
					bug1181Orphan(t, rig, rig.leader, bug1181Add("Email"))
				} else {
					bug1180Retry(t, rig.c, "the first alter", func() error { return rig.addField(context.Background(), rig.leader, "Email") })
				}
				second := make(chan error, 1)
				var started sync.Once
				startSecond := func() {
					started.Do(func() {
						go func() { second <- bug1181AlterUntilInForce(rig, rig.c.Node(disturbance.via(rig)), "Phone") }()
					})
				}
				disturbance.run(t, rig, startSecond)
				select {
				case err := <-second:
					if err != nil {
						t.Fatalf("the second alter: %v", err)
					}
				case <-time.After(3 * time.Minute):
					t.Fatalf("the second alter never returned")
				}
				if down := disturbance.down(rig); down != "" {
					rig.c.Restart(down)
				}
				rig.c.AwaitConverged(60 * time.Second)
				// Email is acknowledged in one case; in the other the second alter publishes it, and
				// the table must never be built without it.
				bug1181AssertEveryMember(t, rig, "Email", "Phone")
			})
		}
	}
}
