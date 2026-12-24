package storage

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// walRepairBannedLocalNames are the vague local names the project bans as
// uninformative. The WAL repair files are walked as source because the
// compiler cannot tell a vague name from a specific one.
var walRepairBannedLocalNames = map[string]bool{
	"data":          true,
	"result":        true,
	"value":         true,
	"temp":          true,
	"info":          true,
	"item":          true,
	"processData":   true,
	"handleRequest": true,
}

// walRepairRuleFindings walks one parsed production file and returns every
// vague local name (when checkNames is set) and function with six or more
// parameters. Parameter fields and named results count like parameters; a
// receiver does not.
func walRepairRuleFindings(fset *token.FileSet, file *ast.File, checkNames bool) []string {
	var findings []string
	checkName := func(ident *ast.Ident) {
		if checkNames && ident != nil && walRepairBannedLocalNames[ident.Name] {
			findings = append(findings, fmt.Sprintf("%s: local name %q is vague; name what it holds", fset.Position(ident.Pos()), ident.Name))
		}
	}
	checkFieldList := func(fields *ast.FieldList) {
		if fields == nil {
			return
		}
		for _, field := range fields.List {
			for _, name := range field.Names {
				checkName(name)
			}
		}
	}
	ast.Inspect(file, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.FuncDecl:
			params := 0
			if typed.Type.Params != nil {
				for _, field := range typed.Type.Params.List {
					if len(field.Names) == 0 {
						params++
					} else {
						params += len(field.Names)
					}
				}
			}
			if params >= 6 {
				findings = append(findings, fmt.Sprintf("%s: %s takes %d parameters; six or more needs a request struct", fset.Position(typed.Pos()), typed.Name.Name, params))
			}
			checkFieldList(typed.Type.Params)
			checkFieldList(typed.Type.Results)
		case *ast.FuncLit:
			checkFieldList(typed.Type.Params)
			checkFieldList(typed.Type.Results)
		case *ast.AssignStmt:
			for _, lhs := range typed.Lhs {
				if ident, ok := lhs.(*ast.Ident); ok {
					checkName(ident)
				}
			}
		case *ast.ValueSpec:
			for _, name := range typed.Names {
				checkName(name)
			}
		case *ast.RangeStmt:
			if ident, ok := typed.Key.(*ast.Ident); ok {
				checkName(ident)
			}
			if ident, ok := typed.Value.(*ast.Ident); ok {
				checkName(ident)
			}
		}
		return true
	})
	return findings
}

// TestWALRepairFilesFollowNameAndParameterRules keeps the WAL repair code's
// naming and request-struct rules from regressing. The vague-name check covers
// the repair files; the parameter rule also covers wal.go, where
// walSegmentDamage lives.
func TestWALRepairFilesFollowNameAndParameterRules(t *testing.T) {
	files := []struct {
		name       string
		checkNames bool
	}{
		{name: "wal.go"},
		{name: "wal_repair.go", checkNames: true},
		{name: "wal_repair_marker.go", checkNames: true},
	}
	fset := token.NewFileSet()
	for _, entry := range files {
		file, err := parser.ParseFile(fset, entry.name, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", entry.name, err)
		}
		for _, finding := range walRepairRuleFindings(fset, file, entry.checkNames) {
			t.Error(finding)
		}
	}
}
