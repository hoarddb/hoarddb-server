package server

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestNoProductionPathOpensAnUnnetworkedNode: the in-process node without a Cluster option exists
// for tests of the wire package alone. No file outside a test may open one, and the server's
// settings carry a Cluster for every configuration, including one built in code with the retired
// enabled field false, which no start reaches through Load.
func TestNoProductionPathOpensAnUnnetworkedNode(t *testing.T) {
	root := ".."
	fileSet := token.NewFileSet()
	var literalCallers, settingsCallers []string
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		parsed, parseErr := parser.ParseFile(fileSet, path, nil, 0)
		if parseErr != nil {
			return parseErr
		}
		ast.Inspect(parsed, func(node ast.Node) bool {
			call, isCall := node.(*ast.CallExpr)
			if !isCall {
				return true
			}
			selector, isSelector := call.Fun.(*ast.SelectorExpr)
			if !isSelector || selector.Sel.Name != "OpenNode" || len(call.Args) != 2 {
				return true
			}
			literal, isLiteral := call.Args[1].(*ast.CompositeLit)
			if !isLiteral {
				settingsCallers = append(settingsCallers, path)
				return true
			}
			for _, element := range literal.Elts {
				if pair, isPair := element.(*ast.KeyValueExpr); isPair {
					if key, isIdent := pair.Key.(*ast.Ident); isIdent && key.Name == "Cluster" {
						literalCallers = append(literalCallers, path)
						return true
					}
				}
			}
			t.Errorf("%s opens a node from a literal with no Cluster option", path)
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("scanning the module for OpenNode calls: %v", err)
	}
	if want := filepath.Join("..", "server", "ring_node.go"); len(settingsCallers) != 1 || settingsCallers[0] != want {
		t.Fatalf("OpenNode is called with settings built elsewhere from: %v, want only %s, whose settings ringNodeSettings builds", settingsCallers, want)
	}

	for name, edit := range map[string]func(*config.Config){
		"the default":              func(*config.Config) {},
		"the retired switch false": func(cfg *config.Config) { cfg.Cluster.Enabled = false },
	} {
		t.Run(name, func(t *testing.T) {
			qs := ringClusterService(t, ringClusterPeerPort(t), nil, nil)
			edit(qs.config)
			settings, listener, settingsErr := qs.ringNodeSettings()
			if settingsErr != nil {
				t.Fatalf("ringNodeSettings: %v", settingsErr)
			}
			if listener != nil {
				t.Cleanup(func() { _ = listener.Close() })
			}
			if settings.Cluster == nil {
				t.Fatal("ringNodeSettings returned no Cluster: the node would open with no peer transport")
			}
		})
	}
}
