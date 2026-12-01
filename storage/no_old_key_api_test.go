package storage_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestNoOldKeyAPIRemains walks the whole module and fails on any use of the
// storage key API that entry-ring unit U1 replaced: BucketPrefix, the
// three-argument Key(slot, id, ns) and the two-argument SlotOf(database,
// bucket). The compiler catches most of these; the walk also covers files a
// build tag hides (bsoncorpus) and keeps the old names from coming back.
func TestNoOldKeyAPIRemains(t *testing.T) {
	fset := token.NewFileSet()
	walkErr := filepath.WalkDir("..", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			switch entry.Name() {
			case "vendor", "testdata", ".git":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "no_old_key_api_test.go") {
			return nil
		}
		file, parseErr := parser.ParseFile(fset, path, nil, 0)
		if parseErr != nil {
			t.Errorf("parse %s: %v", path, parseErr)
			return nil
		}
		for _, finding := range oldKeyFindings(fset, file) {
			t.Error(finding)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("walk module: %v", walkErr)
	}
}

// calleeName returns the called function's bare name for storage.Key,
// storage.SlotOf and the unqualified forms, which count only when the file is
// in package storage (elsewhere a bare Key is some local helper); any other
// selector (a method named Key on some type) returns "".
func calleeName(fun ast.Expr, filePackage string) string {
	switch typed := fun.(type) {
	case *ast.Ident:
		if filePackage != "storage" {
			return ""
		}
		return typed.Name
	case *ast.SelectorExpr:
		if pkg, ok := typed.X.(*ast.Ident); ok && pkg.Name == "storage" {
			return typed.Sel.Name
		}
	}
	return ""
}

// oldKeyFindings returns one message per use of the removed key API in file.
func oldKeyFindings(fset *token.FileSet, file *ast.File) []string {
	var findings []string
	ast.Inspect(file, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.Ident:
			if typed.Name == "BucketPrefix" {
				findings = append(findings, fmt.Sprintf("%s: BucketPrefix was deleted; use storage.Scope or storage.PairPrefix", fset.Position(typed.Pos())))
			}
		case *ast.CallExpr:
			name := calleeName(typed.Fun, file.Name.Name)
			if name == "Key" && len(typed.Args) < 4 && typed.Ellipsis == token.NoPos {
				findings = append(findings, fmt.Sprintf("%s: storage.Key takes (slot, databaseID, bucketID, ns, rest...)", fset.Position(typed.Pos())))
			}
			if name == "SlotOf" && len(typed.Args) != 1 {
				findings = append(findings, fmt.Sprintf("%s: storage.SlotOf takes one placement key", fset.Position(typed.Pos())))
			}
		}
		return true
	})
	return findings
}

// TestOldKeyGuardScoping pins which calls the guard flags, so the scoping
// cannot go vacuous: an unqualified Key is the storage function only inside
// package storage.
func TestOldKeyGuardScoping(t *testing.T) {
	cases := []struct {
		name     string
		source   string
		wantFlag bool
	}{
		{"local one-arg Key outside storage", "package trusttest\nfunc Key(id string) int { return 0 }\nfunc use() { _ = Key(\"a\") }\n", false},
		{"qualified storage.Key with three args", "package other\nfunc use() { _ = storage.Key(a, b, c) }\n", true},
		{"unqualified Key with three args in package storage", "package storage\nfunc use() { _ = Key(a, b, c) }\n", true},
		{"unqualified Key with four args in package storage", "package storage\nfunc use() { _ = Key(a, b, c, d) }\n", false},
	}
	for _, tc := range cases {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, "snippet.go", tc.source, 0)
		if err != nil {
			t.Fatalf("%s: parse: %v", tc.name, err)
		}
		got := len(oldKeyFindings(fset, file)) > 0
		if got != tc.wantFlag {
			t.Errorf("%s: flagged = %v, want %v", tc.name, got, tc.wantFlag)
		}
	}
}
