package wire

import (
	"go/ast"
	"go/parser"
	"go/token"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// A join or replace-node statement without --key-id is refused, so no refusal or start-up warning
// may suggest one.
func TestSuggestedMembershipStatementsNameTheKeyID(t *testing.T) {
	suggestion := regexp.MustCompile(`'((?:join|replace-node) [^']*)'`)
	for _, file := range []string{"membership_text.go", "../raft.go"} {
		tree, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		found := 0
		ast.Inspect(tree, func(node ast.Node) bool {
			expr, ok := node.(ast.Expr)
			if !ok {
				return true
			}
			text, ok := joinedLiterals(expr)
			if !ok {
				return true
			}
			for _, match := range suggestion.FindAllStringSubmatch(text, -1) {
				found++
				if !strings.Contains(match[1], "--key-id ") {
					t.Errorf("%s suggests %q, which is refused without --key-id", file, match[1])
				}
			}
			return false
		})
		if found == 0 {
			t.Errorf("%s: no suggested statement found, so this check reads nothing", file)
		}
	}
}

// joinedLiterals is the text of a string literal, or of a concatenation of string literals.
func joinedLiterals(expr ast.Expr) (string, bool) {
	switch typed := expr.(type) {
	case *ast.BasicLit:
		if typed.Kind != token.STRING {
			return "", false
		}
		text, err := strconv.Unquote(typed.Value)
		return text, err == nil
	case *ast.BinaryExpr:
		left, leftOK := joinedLiterals(typed.X)
		right, rightOK := joinedLiterals(typed.Y)
		return left + right, typed.Op == token.ADD && leftOK && rightOK
	}
	return "", false
}
