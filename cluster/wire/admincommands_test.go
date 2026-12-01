package wire

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestAdminCommandsListsEveryAdminConstant reads this package's own source for string constants
// named Admin<Something> (the cmd values; AdminStorage* are storage words, not commands) and
// requires AdminCommands to list exactly those, so a new command cannot be left out of the
// list a client's per-command table is checked against.
// [BREAK: add `AdminScratchVerb = "scratch_verb"` to a const block and leave it out of AdminCommands]
func TestAdminCommandsListsEveryAdminConstant(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fileSet := token.NewFileSet()
	var files []*ast.File
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fileSet, entry.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, file)
	}
	var declared []string
	for _, file := range files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				value := spec.(*ast.ValueSpec)
				for i, name := range value.Names {
					if !strings.HasPrefix(name.Name, "Admin") || strings.HasPrefix(name.Name, "AdminStorage") || i >= len(value.Values) {
						continue
					}
					literal, ok := value.Values[i].(*ast.BasicLit)
					if !ok || literal.Kind != token.STRING {
						continue
					}
					text, err := strconv.Unquote(literal.Value)
					if err != nil {
						t.Fatal(err)
					}
					declared = append(declared, text)
				}
			}
		}
	}
	listed := AdminCommands()
	slices.Sort(declared)
	sorted := slices.Clone(listed)
	slices.Sort(sorted)
	if !slices.Equal(declared, sorted) {
		t.Fatalf("AdminCommands lists %v but the Admin* constants are %v", sorted, declared)
	}
}
