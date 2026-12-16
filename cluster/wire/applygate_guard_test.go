package wire

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestNoProductionFileSetsApplyGate keeps ClusterOptions.ApplyGate a test seam: it holds a node's
// state machine, so a server that set it would stop applying the log. No non-test file of the
// module outside cluster/harness may set an ApplyGate field, in a composite literal or by
// assignment, except the one line in
// cluster/wire/node.go that hands the composed gate to the Raft. The pattern is
// cluster/raft_appendraw_guard_test.go's. Break: set ApplyGate in any production file.
//
// The same rule holds for BeforePublish and BeforeReadIndexAsk (BUG-1186 seams): no production file sets
// them, in a literal or by assignment. The schemaPublisher literal's own `before:` key reads
// ClusterOptions.BeforePublish through clusterParts.beforePublish and is a different identifier, so it
// needs no exception. Break: write `BeforePublish: f` or `opts.BeforeReadIndexAsk = f` in any
// production file.
// testSeamFields are the ClusterOptions fields only tests set.
var testSeamFields = map[string]bool{"ApplyGate": true, "BeforePublish": true, "BeforeReadIndexAsk": true}

func TestNoProductionFileSetsApplyGate(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	plumbing := filepath.Join(root, "cluster", "wire", "node.go")
	harnessDir := filepath.Join(root, "cluster", "harness") + string(filepath.Separator)
	fset := token.NewFileSet()
	seen, plumbed := 0, 0
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() && (entry.Name() == ".git" || entry.Name() == "vendor" || entry.Name() == "testdata") {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || strings.HasPrefix(path, harnessDir) {
			return nil
		}
		seen++
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(node ast.Node) bool {
			switch n := node.(type) {
			case *ast.KeyValueExpr:
				if key, ok := n.Key.(*ast.Ident); ok && testSeamFields[key.Name] {
					t.Errorf("%s sets a test-seam field in a literal: it is a test seam, nil in production", fset.Position(n.Pos()))
				}
			case *ast.AssignStmt:
				for _, lhs := range n.Lhs {
					sel, ok := lhs.(*ast.SelectorExpr)
					if !ok || !testSeamFields[sel.Sel.Name] {
						continue
					}
					if receiver, ok := sel.X.(*ast.Ident); ok && receiver.Name == "raftConfig" && sel.Sel.Name == "ApplyGate" && path == plumbing {
						plumbed++
						continue
					}
					t.Errorf("%s assigns a test-seam field: it is a test seam, nil in production", fset.Position(n.Pos()))
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen < 50 {
		t.Fatalf("the scan read only %d production files: the module root %s is wrong", seen, root)
	}
	if plumbed == 0 {
		t.Fatalf("no assignment of raftConfig.ApplyGate in %s: the plumbing moved, so this guard no longer sees it", plumbing)
	}
}
