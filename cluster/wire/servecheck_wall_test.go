package wire

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/bootclock"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// stalledBoot is a boot clock that does not move and a wall clock that does: a VM-pause shape.
type stalledBoot struct{ at time.Duration }

func (c stalledBoot) BootNow() time.Duration { return c.at }

type epochZeroState struct{}

func (epochZeroState) State() cluster.ClusterState { return cluster.ClusterState{} }

// heldLease is a ServedLease that took a tick at (boot, wall) and holds a grant, epoch 0, far
// from expiry on the boot clock.
func heldLease(boot, wall time.Duration) *ServedLease {
	cfg := machine.LeaseConfig{Heartbeat: 100 * time.Millisecond, StepDown: 2 * time.Second, Members: 3, WallClock: true}
	lease := NewServedLease(cfg)
	lease.state = machine.LeaseState{Held: true, Until: boot + 2*time.Second, RenewedAt: boot - 10*time.Millisecond, TickAt: boot, TickWall: wall, Term: 3}
	return lease
}

// BUG-1178: with the boot clock stalled and the wall clock 5 s on, each of the three serve paths
// refuses at serve time, not at the next tick; with the wall clock in step each still serves.
func TestEveryServePathRefusesWhenTheWallClockOutranAStalledBootClock(t *testing.T) {
	const boot = 10 * time.Second
	const wall0 = 5000 * time.Hour
	topo := NewClusterTopology("n1", epochZeroState{})
	for _, tc := range []struct {
		name     string
		wallNow  time.Duration
		wantOK   bool
		decision func(wall func() time.Duration, lease *ServedLease) bool
	}{
		{"writer, stalled", wall0 + 5*time.Second, false, func(wall func() time.Duration, lease *ServedLease) bool {
			w := &Writer{cfg: WriterConfig{Clock: stalledBoot{boot}, Wall: wall, Lease: lease, Topology: topo}}
			return w.leaseDecision().Valid
		}},
		{"read gate, stalled", wall0 + 5*time.Second, false, func(wall func() time.Duration, lease *ServedLease) bool {
			g := &ReadGate{cfg: ReadGateConfig{Clock: stalledBoot{boot}, Wall: wall, Lease: lease, Topology: topo}}
			return g.leaseDecision().Valid
		}},
		{"describe, stalled", wall0 + 5*time.Second, false, func(wall func() time.Duration, lease *ServedLease) bool {
			return nodeLive{node: &Node{lease: lease, topology: topo}, clock: bootclock.New(), wall: wall}.LeaseValid()
		}},
		{"writer, in step", wall0, true, func(wall func() time.Duration, lease *ServedLease) bool {
			w := &Writer{cfg: WriterConfig{Clock: stalledBoot{boot}, Wall: wall, Lease: lease, Topology: topo}}
			return w.leaseDecision().Valid
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lease := heldLease(boot, wall0)
			if tc.name == "describe, stalled" {
				// nodeLive reads the real boot clock; hold the lease far from expiry on it.
				now := bootclock.New().BootNow()
				lease = heldLease(now, wall0)
			}
			wall := func() time.Duration { return tc.wallNow }
			if got := tc.decision(wall, lease); got != tc.wantOK {
				t.Fatalf("lease valid = %v, want %v", got, tc.wantOK)
			}
		})
	}
}

// BUG-1178: production code builds each serve path's config with the node's wall source, and
// builds a ServeCheck only in serveCheckNow. A nil or absent source is a skipped cross-check, so
// a site that forgets it, sets it to nil, or a new literal beside the helper would quietly
// reopen the gap.
func TestEveryProductionServePathIsBuiltWithAWallSource(t *testing.T) {
	fset := token.NewFileSet()
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("list the package files: %v", err)
	}
	want := map[string]bool{"WriterConfig": false, "ReadGateConfig": false, "nodeLive": false}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		for _, decl := range file.Decls {
			inHelper := false
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "serveCheckNow" {
				inHelper = true
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				lit, ok := n.(*ast.CompositeLit)
				if !ok {
					return true
				}
				sel, isSel := lit.Type.(*ast.SelectorExpr)
				if isSel && sel.Sel.Name == "ServeCheck" && !inHelper {
					t.Errorf("%s: a machine.ServeCheck literal outside serveCheckNow builds a check with no wall reading", fset.Position(lit.Pos()))
				}
				ident, ok := lit.Type.(*ast.Ident)
				if !ok {
					return true
				}
				if _, tracked := want[ident.Name]; !tracked {
					return true
				}
				want[ident.Name] = true
				for _, elt := range lit.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					if key, ok := kv.Key.(*ast.Ident); ok && (key.Name == "Wall" || key.Name == "wall") {
						if val, ok := kv.Value.(*ast.Ident); ok && val.Name == "wallClock" {
							return true
						}
						t.Errorf("%s: a %s literal sets its wall source to something other than wallClock", fset.Position(kv.Pos()), ident.Name)
						return true
					}
				}
				t.Errorf("%s: a %s literal sets no wall source, so its serve check skips the wall cross-check", fset.Position(lit.Pos()), ident.Name)
				return true
			})
		}
	}
	for typeName, seen := range want {
		if !seen {
			t.Errorf("no production %s literal found: the guard no longer covers it", typeName)
		}
	}
}
