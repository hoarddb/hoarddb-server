package wire

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestClusterPartsNodeIsSetOnlyInItsLiteral: clusterParts.node is read by the Raft apply hook
// (onApply) on the FSM goroutine with no lock, from the first state OpenRaft applies. It is
// safe only because wire()'s clusterParts literal sets it before Raft starts and nothing writes
// it after. A second assignment (peers() had `c.node = n`) is a write the apply goroutine reads
// concurrently: the race detector reported it in TestRandomScheduleWithLogCuts. The race needs
// an apply to land inside peers(), so a timing test would rarely catch it; this test rejects
// the assignment itself. No non-test file of the package may assign a field named node through
// a clusterParts value (c, parts, or any x.cl). [BREAK: put `c.node = n` back in Node.peers]
func TestClusterPartsNodeIsSetOnlyInItsLiteral(t *testing.T) {
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		file, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			assign, ok := node.(*ast.AssignStmt)
			if !ok {
				return true
			}
			for _, lhs := range assign.Lhs {
				sel, ok := lhs.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != "node" || !namesClusterParts(sel.X) {
					continue
				}
				t.Errorf("%s assigns clusterParts.node after wire() built the parts: the Raft apply hook reads it on the FSM goroutine with no lock, so set it only in the clusterParts literal, before Raft starts", fset.Position(assign.Pos()))
			}
			return true
		})
	}
}

// namesClusterParts reports whether expr is how this package names a *clusterParts: the
// receiver c, the local parts, or a Node's cl field.
func namesClusterParts(expr ast.Expr) bool {
	switch x := expr.(type) {
	case *ast.Ident:
		return x.Name == "c" || x.Name == "parts"
	case *ast.SelectorExpr:
		return x.Sel.Name == "cl"
	}
	return false
}
