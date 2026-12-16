package cli

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"
)

// TestRouteTableIsTotal pins the three ways the table can drift from the grammar: a form with no
// row, a dispatch case with no row, and a row whose example does not parse.
func TestRouteTableIsTotal(t *testing.T) {
	t.Run("every form has exactly one row and every row names a form", func(t *testing.T) {
		forms := map[string]bool{}
		for _, form := range ringForms {
			forms[form.Verb] = true
		}
		rows := map[string]int{}
		for _, row := range routes {
			rows[row.Verb]++
			if !forms[row.Verb] {
				t.Errorf("route %q names no ringForms verb", row.Verb)
			}
		}
		for verb := range forms {
			if rows[verb] != 1 {
				t.Errorf("ringForms verb %q has %d route rows, want 1", verb, rows[verb])
			}
		}
		for _, stop := range []string{"exit", "quit"} {
			if _, ok := lookupRoute(stop); ok {
				t.Errorf("%q has a route row, but it is handled before routing", stop)
			}
		}
	})
	t.Run("every dispatch case has a row", func(t *testing.T) {
		for _, verb := range dispatchedVerbs(t) {
			if _, ok := lookupRoute(verb); !ok {
				t.Errorf("RingSession dispatches %q and the route table has no row for it", verb)
			}
		}
	})
	t.Run("every example parses", func(t *testing.T) {
		if len(routes) == 0 {
			t.Fatal("the route table is empty")
		}
		for _, row := range routes {
			if row.Example == "" {
				t.Errorf("route %q has no example", row.Verb)
				continue
			}
			st, err := Parse(row.Example, "app")
			if err != nil {
				t.Errorf("route %q example %q does not parse: %v", row.Verb, row.Example, err)
			} else if st.Verb != row.Verb {
				t.Errorf("route %q example %q parses as verb %q", row.Verb, row.Example, st.Verb)
			}
		}
	})
}

// TestRouteCoreSetIsTheSixteenVerbs pins which rows are core; each has a result (12.3, 12.4, 13).
func TestRouteCoreSetIsTheSixteenVerbs(t *testing.T) {
	want := map[string]bool{"use": true, "show databases": true, "show buckets": true, "describe bucket": true,
		"status": true, "create database": true, "alter database": true, "create bucket": true, "alter bucket": true, "drop bucket": true,
		"insert": true, "get": true, "list": true, "count": true, "update": true, "delete": true}
	for _, row := range routes {
		if got := row.Tier == tierCore; got != want[row.Verb] {
			t.Errorf("route %q core = %v, want %v", row.Verb, got, want[row.Verb])
		}
	}
	for verb := range want {
		if _, ok := lookupRoute(verb); !ok {
			t.Errorf("core verb %q has no route row", verb)
		}
	}
}

// dispatchedVerbs collects every string literal a `st.Verb` switch case or comparison names in the
// ring dispatch functions.
func dispatchedVerbs(t *testing.T) []string {
	t.Helper()
	files := []string{"ringexec.go", "ringkeyed.go", "ringusers.go"}
	wanted := map[string]bool{"run": true, "keyed": true, "userStatement": true, "membership": true}
	isVerb := func(expr ast.Expr) bool {
		sel, ok := expr.(*ast.SelectorExpr)
		return ok && sel.Sel.Name == "Verb"
	}
	var verbs []string
	add := func(expr ast.Expr) {
		if lit, ok := expr.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			text, err := strconv.Unquote(lit.Value)
			if err != nil {
				t.Fatalf("unquoting %s: %v", lit.Value, err)
			}
			verbs = append(verbs, text)
		}
	}
	fileSet := token.NewFileSet()
	for _, name := range files {
		parsed, err := parser.ParseFile(fileSet, name, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || !wanted[fn.Name.Name] {
				continue
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				switch n := node.(type) {
				case *ast.SwitchStmt:
					if n.Tag == nil || !isVerb(n.Tag) {
						return true
					}
					for _, clause := range n.Body.List {
						for _, expr := range clause.(*ast.CaseClause).List {
							add(expr)
						}
					}
				case *ast.BinaryExpr:
					if n.Op == token.EQL && isVerb(n.X) {
						add(n.Y)
					}
				}
				return true
			})
		}
	}
	if len(verbs) < 20 {
		t.Fatalf("the walk found only %d dispatch literals: %v", len(verbs), verbs)
	}
	return verbs
}

// TestJSONUnsupportedIsDefaultDeny: the first rest statement stops the run at its own index and
// origin, before any earlier statement is applied.
func TestJSONUnsupportedIsDefaultDeny(t *testing.T) {
	live := u52LiveServer(t)
	file := writeStatements(t, "use app\nshow users\nuser list\n")
	got := runJSONWith(t, nil, "", "-insecure", "-address", live, "-user", "root", "-password="+u80RootPassword, "--json", "-f", file)
	if got.status != ExitUsage {
		t.Fatalf("status %d, want %d; stderr %q", got.status, ExitUsage, got.stderr)
	}
	if len(got.stdout.writes) != 1 {
		t.Fatalf("%d writes %q, want one object", len(got.stdout.writes), got.stdout.writes)
	}
	var object struct {
		Index  int    `json:"index"`
		Origin string `json:"origin"`
		OK     bool   `json:"ok"`
		Error  struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(got.stdout.writes[0]), &object); err != nil {
		t.Fatalf("decoding %q: %v", got.stdout.writes[0], err)
	}
	if object.Index != 2 || object.OK || object.Error.Code != "JSON_UNSUPPORTED" || !strings.HasSuffix(object.Origin, ":2") {
		t.Fatalf("object %+v, want index 2 (the FIRST rest statement, not the last at 3), not ok, JSON_UNSUPPORTED, origin ending :2 (%q)", object, got.stdout.writes[0])
	}
	if shown := runOneShotArgs(t, live, "", "-c", "show databases"); strings.Contains(shown.stdout, "app") {
		t.Fatalf("statement 1 ran although statement 2 has no --json form:\n%s", shown.stdout)
	}
}

// TestJSONUnsupportedDoesNotDial: the address is closed, so a dial would be exit 6.
func TestJSONUnsupportedDoesNotDial(t *testing.T) {
	addr, _ := reserveLoopbackPort()
	got := runJSONWith(t, nil, "", "-insecure", "-address", addr, "-user", "root", "-password="+u80RootPassword, "--json", "-c", "show users")
	if got.status != ExitUsage {
		t.Fatalf("status %d, want %d; stderr %q", got.status, ExitUsage, got.stderr)
	}
	if len(got.stdout.writes) != 1 || !strings.Contains(got.stdout.writes[0], "JSON_UNSUPPORTED") {
		t.Fatalf("stdout %q, want one JSON_UNSUPPORTED object", got.stdout.writes)
	}
}
