package sealed

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"
)

// TestNoPurposeReusesARetiredByte: 0x09 and 0x0A sealed files no node writes any more. A new
// Purpose constant on either byte would make an old file of that kind open as the new kind.
func TestNoPurposeReusesARetiredByte(t *testing.T) {
	parsed, err := parser.ParseFile(token.NewFileSet(), "sealed.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	ast.Inspect(parsed, func(node ast.Node) bool {
		spec, ok := node.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for index, name := range spec.Names {
			if !strings.HasPrefix(name.Name, "Purpose") || index >= len(spec.Values) {
				continue
			}
			literal, isLiteral := spec.Values[index].(*ast.BasicLit)
			if !isLiteral {
				continue
			}
			value, err := strconv.ParseUint(literal.Value, 0, 8)
			if err != nil {
				t.Fatalf("%s: %v", name.Name, err)
			}
			checked++
			if value == 0x09 || value == 0x0A {
				t.Errorf("%s is 0x%02X, a retired purpose byte", name.Name, value)
			}
		}
		return true
	})
	if checked < 10 {
		t.Fatalf("read only %d Purpose constants from sealed.go", checked)
	}
}
