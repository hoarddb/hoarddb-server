package storage

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

// TestStoreDirectoryLockHasNoDeadWrapper: the node and the offline repair lock
// the log directory, and the first-flush repair calls lockDirectory directly.
// An exported store-directory wrapper has no caller and must not stay behind.
func TestStoreDirectoryLockHasNoDeadWrapper(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("listing the storage package files: %v", err)
	}
	fileSet := token.NewFileSet()
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		parsed, parseErr := parser.ParseFile(fileSet, path, nil, 0)
		if parseErr != nil {
			t.Fatalf("parsing %s: %v", path, parseErr)
		}
		for _, decl := range parsed.Decls {
			function, isFunction := decl.(*ast.FuncDecl)
			if !isFunction || function.Recv != nil || function.Name.Name != "LockStoreDirectory" {
				continue
			}
			t.Errorf("%s exports LockStoreDirectory at %s, but no caller exists; log locking is LockLogDirectory and internal callers use lockDirectory",
				path, fileSet.Position(function.Pos()))
		}
	}
}

// TestWALSegmentDamageRequiresItsLog: openSegmentView is the only constructor
// of walSegmentView and always binds the WAL, so damage must not carry a
// fallback for a missing one.
func TestWALSegmentDamageRequiresItsLog(t *testing.T) {
	fileSet := token.NewFileSet()
	parsed, err := parser.ParseFile(fileSet, "wal_reader.go", nil, 0)
	if err != nil {
		t.Fatalf("parsing wal_reader.go: %v", err)
	}
	found := false
	for _, decl := range parsed.Decls {
		function, isFunction := decl.(*ast.FuncDecl)
		if !isFunction || function.Name.Name != "damage" || !isWalSegmentViewMethod(function) {
			continue
		}
		found = true
		ast.Inspect(function.Body, func(node ast.Node) bool {
			binary, isBinary := node.(*ast.BinaryExpr)
			if !isBinary || (binary.Op != token.EQL && binary.Op != token.NEQ) {
				return true
			}
			if comparesSelectorWithNil(binary.X, binary.Y, "v", "w") || comparesSelectorWithNil(binary.Y, binary.X, "v", "w") {
				t.Errorf("walSegmentView.damage checks a missing WAL at %s, but openSegmentView always sets it",
					fileSet.Position(binary.Pos()))
			}
			return true
		})
	}
	if !found {
		t.Fatal("wal_reader.go has no (*walSegmentView).damage method")
	}
}

func isWalSegmentViewMethod(function *ast.FuncDecl) bool {
	if function.Recv == nil || len(function.Recv.List) != 1 {
		return false
	}
	receiver := function.Recv.List[0].Type
	if pointer, isPointer := receiver.(*ast.StarExpr); isPointer {
		receiver = pointer.X
	}
	identifier, isIdentifier := receiver.(*ast.Ident)
	return isIdentifier && identifier.Name == "walSegmentView"
}

func comparesSelectorWithNil(selectorExpr, nilExpr ast.Expr, receiver, field string) bool {
	selector, isSelector := selectorExpr.(*ast.SelectorExpr)
	if !isSelector {
		return false
	}
	identifier, isIdentifier := selector.X.(*ast.Ident)
	if !isIdentifier || identifier.Name != receiver || selector.Sel.Name != field {
		return false
	}
	nilIdentifier, isNilIdentifier := nilExpr.(*ast.Ident)
	return isNilIdentifier && nilIdentifier.Name == "nil"
}
