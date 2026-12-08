package cli

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// oldClientPrefix is the error prefix of the in-tree package the CLI dialled before it moved to the
// hoarddb-go driver, whose errors start "ring: ". Nothing inside cli/ may expect it: the driver
// cannot write it, so a fake error that carries it proves nothing and a rewrite that strips it is
// dead code (BUG-1054). It is assembled so this file does not match itself.
var oldClientPrefix = "ring" + "client: "

// TestNoCLITextExpectsTheOldClientPrefix scans the package's string literals for the prefix the
// pinned driver never writes: fake driver errors, test inputs and banned lists included.
func TestNoCLITextExpectsTheOldClientPrefix(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("listing the package's files: %v", err)
	}
	for _, path := range files {
		set := token.NewFileSet()
		file, err := parser.ParseFile(set, path, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", path, err)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				return true
			}
			text, err := strconv.Unquote(literal.Value)
			if err != nil {
				return true
			}
			if strings.Contains(text, oldClientPrefix) {
				t.Errorf("%s: a string literal names the prefix the driver never writes: %q", set.Position(literal.Pos()), text)
			}
			return true
		})
	}
}
