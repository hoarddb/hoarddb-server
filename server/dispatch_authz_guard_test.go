package server

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"unicode"

	"github.com/hoarddb/hoarddb-server/transport"
)

// preAuthorizeGates is the recorded decision for every opcode NewHandler
// dispatches before s.authorize runs. Such an opcode never meets opRules, so
// it needs two other gates, and the guard below checks both rather than
// taking this comment's word for them:
//
//   - the driver listener refuses it by name (transport/tcp.go,
//     isNodeToNodeOpcode), so a user session cannot send it at all, and
//   - a ring node, the only layout there is, refuses it whatever session
//     sends it: oldModeProbes has a row that sends it on a session holding
//     the node identity, the most a connection could hold, and
//     TestRingNodeRefusesEveryOldModeOpcode runs that row and reads the
//     refusal.
//
// The value says why the opcode cannot go behind the gate instead. The list is
// empty: the eight node-to-node opcodes of the earlier cluster mode were the
// only entries, and NewHandler now refuses them below the gate with the
// operator's three. An opcode dispatched above the gate fails the guard until
// it is recorded here with both gates in place.
var preAuthorizeGates = map[string]string{}

// TestNoOpcodeIsDispatchedBeforeAuthorizeWithoutARecordedGate guards the cause
// of the authorization-gate defect: NewHandler dispatched the operator-facing cluster opcodes in the
// node-to-node switch above s.authorize, so their cluster-manager rules in opRules
// never ran. Any opcode dispatched above the gate must be in preAuthorizeGates,
// and the two gates that list promises must exist: one in transport's source,
// one as a row of the refusal table a ring node is run against.
//
// It reads the order of dispatch in NewHandler and the text of no handler, so
// it holds as it stands once the list above is empty: an opcode dispatched
// before s.authorize then fails it as one with no recorded gate.
func TestNoOpcodeIsDispatchedBeforeAuthorizeWithoutARecordedGate(t *testing.T) {
	fileSet := token.NewFileSet()
	order := readDispatchOrder(t, fileSet)
	if len(order.below) == 0 {
		t.Fatal("found no opcode dispatched below s.authorize in NewHandler; the guard no longer reads the dispatch order and proves nothing")
	}
	if len(preAuthorizeGates) > 0 && len(order.above) == 0 {
		t.Fatal("found no opcode dispatched before s.authorize in NewHandler although preAuthorizeGates records some; the guard no longer reads the dispatch order")
	}
	refusedOnDriver := driverRefusedOpcodes(t, fileSet)
	// The wire name of every opcode the refusal table sends on a session
	// holding the node identity.
	refusedByARingNode := make(map[string]bool)
	for _, probe := range oldModeProbes {
		if probe.session == "member" {
			refusedByARingNode[probe.op.String()] = true
		}
	}

	names := make([]string, 0, len(order.above))
	for name := range order.above {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		if _, recorded := preAuthorizeGates[name]; !recorded {
			t.Errorf("%s is dispatched before s.authorize in NewHandler with no recorded gate: its opRules entry never runs. "+
				"Dispatch it below s.authorize, or, if it is node-to-node traffic, record it in preAuthorizeGates", name)
			continue
		}
		if !refusedOnDriver[name] {
			t.Errorf("%s is dispatched before s.authorize but transport's isNodeToNodeOpcode does not refuse it on the driver listener", name)
		}
		if wireName := opcodeWireName(name); !refusedByARingNode[wireName] {
			t.Errorf("%s (%s) is dispatched before s.authorize but oldModeProbes has no row that sends it on a session holding the node identity: "+
				"nothing shows a ring node refuses it. Add the row; TestRingNodeRefusesEveryOldModeOpcode runs it", name, wireName)
		}
	}
	for name := range preAuthorizeGates {
		if _, stillDispatched := order.above[name]; !stillDispatched {
			t.Errorf("preAuthorizeGates records %s, which NewHandler no longer dispatches before s.authorize; delete the entry", name)
		}
	}
}

// TestOpcodeWireNameMatchesTransport: the guard pairs an opcode constant's
// name with the opcode by its wire name, so the conversion must give the name
// transport prints.
func TestOpcodeWireNameMatchesTransport(t *testing.T) {
	for constant, opcode := range map[string]transport.Opcode{
		"OpGossip": transport.OpGossip, "OpReplPush": transport.OpReplPush, "OpClusterPropose": transport.OpClusterPropose,
		"OpMigrateStart": transport.OpMigrateStart, "OpMigrateData": transport.OpMigrateData, "OpMigrateDone": transport.OpMigrateDone,
		"OpVersionedGet": transport.OpVersionedGet, "OpMembershipChange": transport.OpMembershipChange,
		"OpUserCreate": transport.OpUserCreate, "OpPut": transport.OpPut,
	} {
		if got := opcodeWireName(constant); got != opcode.String() {
			t.Errorf("opcodeWireName(%q) = %q, transport prints %q", constant, got, opcode.String())
		}
	}
}

// opcodeWireName turns the name of an opcode constant, OpVersionedGet, into
// the name transport prints for it, VERSIONED_GET.
func opcodeWireName(constant string) string {
	var wire strings.Builder
	for i, letter := range strings.TrimPrefix(constant, "Op") {
		if unicode.IsUpper(letter) && i > 0 {
			wire.WriteByte('_')
		}
		wire.WriteRune(unicode.ToUpper(letter))
	}
	return wire.String()
}

// dispatchOrder is the opcodes NewHandler names in a case clause, by the side
// of its s.authorize call they are on. above maps each opcode dispatched
// before the gate to the handler it is dispatched to.
type dispatchOrder struct {
	above map[string]string
	below map[string]bool
}

// readDispatchOrder reads NewHandler's case clauses and where each sits
// relative to its s.authorize call.
func readDispatchOrder(t *testing.T, fileSet *token.FileSet) dispatchOrder {
	t.Helper()
	parsed, err := parser.ParseFile(fileSet, "dispatch.go", nil, 0)
	if err != nil {
		t.Fatalf("parsing dispatch.go: %v", err)
	}
	var newHandler *ast.FuncDecl
	for _, decl := range parsed.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "NewHandler" {
			newHandler = fn
		}
	}
	if newHandler == nil {
		t.Fatal("dispatch.go has no NewHandler; point the guard at the function that holds the authorization gate")
	}

	gate := token.NoPos
	ast.Inspect(newHandler, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		if callee, ok := call.Fun.(*ast.SelectorExpr); ok && callee.Sel.Name == "authorize" && gate == token.NoPos {
			gate = call.Pos()
		}
		return true
	})
	if gate == token.NoPos {
		t.Fatal("NewHandler never calls authorize; the authorization gate is gone")
	}

	order := dispatchOrder{above: make(map[string]string), below: make(map[string]bool)}
	ast.Inspect(newHandler, func(node ast.Node) bool {
		clause, ok := node.(*ast.CaseClause)
		if !ok {
			return true
		}
		handlerName := ""
		ast.Inspect(clause, func(inner ast.Node) bool {
			if call, ok := inner.(*ast.CallExpr); ok && handlerName == "" {
				if callee, ok := call.Fun.(*ast.Ident); ok {
					handlerName = callee.Name
				}
			}
			return true
		})
		for _, expr := range clause.List {
			opcode, ok := expr.(*ast.SelectorExpr)
			if !ok || !strings.HasPrefix(opcode.Sel.Name, "Op") {
				continue
			}
			if clause.Pos() > gate {
				order.below[opcode.Sel.Name] = true
				continue
			}
			order.above[opcode.Sel.Name] = handlerName
		}
		return true
	})
	return order
}

// driverRefusedOpcodes is the set of opcodes transport's isNodeToNodeOpcode
// names, which the driver listener refuses before any handler runs.
func driverRefusedOpcodes(t *testing.T, fileSet *token.FileSet) map[string]bool {
	t.Helper()
	parsed, err := parser.ParseFile(fileSet, filepath.Join("..", "transport", "tcp.go"), nil, 0)
	if err != nil {
		t.Fatalf("parsing transport/tcp.go: %v", err)
	}
	refused := make(map[string]bool)
	for _, decl := range parsed.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "isNodeToNodeOpcode" {
			continue
		}
		ast.Inspect(fn, func(node ast.Node) bool {
			clause, ok := node.(*ast.CaseClause)
			if !ok {
				return true
			}
			for _, expr := range clause.List {
				if opcode, ok := expr.(*ast.Ident); ok {
					refused[opcode.Name] = true
				}
			}
			return true
		})
	}
	if len(refused) == 0 {
		t.Fatal("transport/tcp.go has no isNodeToNodeOpcode cases; the driver listener's refusal by name is gone or has moved")
	}
	return refused
}
