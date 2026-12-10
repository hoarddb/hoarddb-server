package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// retiredProtoTypes are the server/proto.go types the static rows used to build
// their payloads from. server/proto.go dies with the legacy protocol (D2c), so a
// static row that names one of them again makes the generator die with it.
var retiredProtoTypes = []string{"FindRequest", "ErrorResponse", "AuthFailResponse", "DeleteResponse"}

// TestTheStaticRowsBuildTheirPayloadsFromLocalTypes: the rows that need no
// server (frame, decode-static, trust) build their payloads from staticwire.go,
// never from a type in server/proto.go.
//
// The check reads the source because that is the only thing that can see an
// import: a payload built from server.ErrorResponse encodes the same bytes, so
// no vector comparison can tell the two apart today.
func TestTheStaticRowsBuildTheirPayloadsFromLocalTypes(t *testing.T) {
	builders := map[string]bool{"frameVectors": true, "decodeVectors": true, "trustVectors": true}
	found := map[string]bool{}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("reading the package directory: %v", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		for _, decl := range file.Decls {
			builder, ok := decl.(*ast.FuncDecl)
			if !ok || !builders[builder.Name.Name] {
				continue
			}
			found[builder.Name.Name] = true
			ast.Inspect(builder.Body, func(node ast.Node) bool {
				selector, ok := node.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				qualified, ok := selector.X.(*ast.Ident)
				if !ok || qualified.Name != "server" {
					return true
				}
				for _, retired := range retiredProtoTypes {
					if selector.Sel.Name == retired {
						t.Errorf("%s in %s builds a static payload from server.%s: use the local struct in staticwire.go, because server/proto.go does not survive the legacy protocol",
							builder.Name.Name, name, retired)
					}
				}
				return true
			})
		}
	}
	for builder := range builders {
		if !found[builder] {
			t.Fatalf("no function %s in the package: the builders moved, so this check no longer covers the static rows", builder)
		}
	}
}
