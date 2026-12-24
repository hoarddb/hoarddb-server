package wire

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// entrySiteClasses classifies every function of this package that looks a field up in a bucket's table
// with entryNamed or entryByID, so a new site cannot join without someone deciding how it meets a node
// that is behind (BUG-1186). The value starts with the class, then the reason:
//
//	wrapped        by name, inside Node.withCurrentTable or ringServer.currentByName: a refusal catches the node up and judges again
//	by-name-todo   by name, no wrapper yet: the verb has no production caller, or it is still to be wrapped
//	by-id          by id, after ringServer.admitIn: a header ahead of the node caught it up (admitAhead)
//	owner side     judged by the node that owns the slot, with its own declaration
//	not a refusal  reads the table to build something and never refuses a name as undeclared
var entrySiteClasses = map[string]string{
	"Node.refuseExpiryOnDocuments": "not a refusal: compares the alter's expiry field with the declaration it rewrites",
	"Reader.aggregateNames":        "owner side: the owner names the aggregate's fields from its own declaration",
	"Reader.checkForwardedField":   "owner side: the owner judges a forwarded read",
	"SlotScanner.plan":             "owner side: the slot owner's filter plan; SlotScanner.planCurrent catches the owner up when a name is missing (BUG-1191)",
	"alterRun.owedNote":            "not a refusal: the alter's own bookkeeping",
	"bucketRef.documentFieldOps":   "wrapped: Node.Insert and Node.Upsert; Node.Update returns the bare refusal (no production caller)",
	"fieldIDNotDeclared":           "not a refusal: names an id its caller already refused, for the refusal text (BUG-1189)",
	"fieldNotDeclared":             "not a refusal: its caller already judged the name against the same table (every caller is classified here); it only picks the refusal text, the store text when that table declares the name as a store",
	"bucketRef.filterNames":        "wrapped: ringServer.serveCount runs it through ringServer.currentByName before the count fans out",
	"bucketRef.fieldWord":          "not a refusal: names a field id in a message",
	"bucketRef.projection":         "wrapped: ringServer.read, serveGetMany and serveList through ringServer.currentByName, Node.GetFields through withCurrentTable; listPage returns the bare refusal",
	"bucketRef.referenceRefusal":   "by-name-todo: ring expand plan (dispatch 3)",
	"bucketRef.renameOps":          "by-name-todo: Node.Update has no production caller",
	"bucketRef.renameRefusal":      "by-name-todo: Node.Update has no production caller",
	"bucketRef.scalarRefusals":     "by-id: admitIn catches the node up when the header is ahead, and a write's header equals the table's version (checkDeclaredVersion): the update's operand check",
	"bucketRef.storeField":         "by-name-todo: store verbs have no production caller",
	"bucketRef.updateOps":          "by-name-todo: Node.Update has no production caller",
	"buildExpireTable":             "not a refusal: the alter's own validation",
	"checkExpandWhere":             "wrapped: ringServer.expandRows runs resolveSpec through ringServer.currentByName",
	"declaredReference":            "wrapped: ringServer.expandRows runs resolveSpec through ringServer.currentByName",
	"dropExpiryOfDroppedFields":    "not a refusal: the alter's own bookkeeping",
	"expandFieldRefusal":           "wrapped: checkExpandNearFields tags a missing name, and its callers (ringServer.read, serveList) run it through ringServer.currentByName",
	"checkExpandNearFields":        "wrapped: ringServer.read and serveList run it through ringServer.currentByName",
	"ringServer.resolveSpec":       "wrapped: ringServer.expandRows runs it through ringServer.currentByName",
	"ringCheckDocument":            "by-id: admitIn catches the node up when the header is ahead, and a write's header equals the table's version (checkDeclaredVersion)",
	"ringCheckGuard":               "by-id: admitIn catches the node up when the header is ahead, and a write's header equals the table's version (checkDeclaredVersion)",
	"ringGuardedReply":             "by-id: admitIn catches the node up when the header is ahead, and a write's header equals the table's version (checkDeclaredVersion)",
	"ringServer.fieldOf":           "by-id: store reads and writes. admitIn catches the node up when the header is ahead; a write's header equals the table's version; a read under an older header is judged by the node's newer table, as before",
	"ringServer.writeUpdate":       "by-id: admitIn catches the node up when the header is ahead, and a write's header equals the table's version (checkDeclaredVersion)",
	"storeCall.fieldName":          "by-name-todo: the id comes from bucketRef.storeField; no production caller",
	"storeCall.takes":              "by-name-todo: the id comes from bucketRef.storeField; no production caller",
}

// entryFunc names a function declaration as "Recv.Name" or "Name".
func entryFunc(decl *ast.FuncDecl) string {
	if decl.Recv == nil || len(decl.Recv.List) == 0 {
		return decl.Name.Name
	}
	receiver := decl.Recv.List[0].Type
	if star, ok := receiver.(*ast.StarExpr); ok {
		receiver = star.X
	}
	if ident, ok := receiver.(*ast.Ident); ok {
		return ident.Name + "." + decl.Name.Name
	}
	return decl.Name.Name
}

// calledNames is every function or method name a node calls, by name only: the check over-approximates
// a call graph, which is the safe side for a rule that forbids a call.
func calledNames(root ast.Node) []string {
	var names []string
	ast.Inspect(root, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch fn := call.Fun.(type) {
		case *ast.Ident:
			names = append(names, fn.Name)
		case *ast.SelectorExpr:
			names = append(names, fn.Sel.Name)
		}
		return true
	})
	return names
}

// pairClosureMethods are the PairSet methods whose function-literal argument runs under a pair lock or
// on a pair's own goroutine: the catch-up waits for the state machine, which waits for pair locks.
var pairClosureMethods = map[string]bool{"With": true, "WithHeld": true, "WithPipeline": true, "Held": true, "OnDrop": true}

// TestEntryFieldSitesAreClassified holds two rules. Every function that calls entryNamed or entryByID is
// classified above, and no entry is stale. And no code that runs under a pair lock (a closure passed to
// a PairSet method) or on the schema publisher's goroutine (the state machine's) can reach
// catchUpSchema: the catch-up waits for that goroutine, so it would wait for itself.
//
// The guard is name-based, with no types. A call named catchUpSchema, withCurrentTable, Insert or Upsert
// inside a pair closure fails it even when the name belongs to another type (the safe side: Node.Insert
// and Node.Upsert run the catch-up). Calls are followed into other functions only when the name has one
// declaration. A call through a func value or an interface is not seen.
// [BREAK: an unlisted call added; a catchUpSchema call placed inside a WithHeld closure]
func TestEntryFieldSitesAreClassified(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	callers := map[string]bool{}
	bodies := map[string][]ast.Node{}
	var pairClosures []ast.Node
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, declaration := range file.Decls {
			decl, ok := declaration.(*ast.FuncDecl)
			if !ok || decl.Body == nil {
				continue
			}
			name := entryFunc(decl)
			bodies[decl.Name.Name] = append(bodies[decl.Name.Name], decl.Body)
			for _, called := range calledNames(decl.Body) {
				if (called == "entryNamed" || called == "entryByID") && decl.Name.Name != "entryNamed" && decl.Name.Name != "entryByID" {
					callers[name] = true
				}
			}
			ast.Inspect(decl.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				selector, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || !pairClosureMethods[selector.Sel.Name] {
					return true
				}
				for _, argument := range call.Args {
					if literal, ok := argument.(*ast.FuncLit); ok {
						pairClosures = append(pairClosures, literal.Body)
					}
				}
				return true
			})
		}
	}
	for _, name := range slices.Sorted(maps.Keys(callers)) {
		if entrySiteClasses[name] == "" {
			t.Errorf("%s looks a field up in a bucket's table and is not classified in entrySiteClasses: say how it meets a node that is behind", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(entrySiteClasses)) {
		if !callers[name] {
			t.Errorf("entrySiteClasses lists %s, which no longer calls entryNamed or entryByID", name)
		}
	}

	forbidden := map[string]bool{"catchUpSchema": true, "withCurrentTable": true, "Insert": true, "Upsert": true,
		"catchUp": true, "catchUpFrame": true, "currentByName": true, "planCurrent": true, "scanCatchUp": true, "pacedRound": true, "describeCatchUp": true, "awaitCommittedPublished": true, "admitAhead": true, "ClientBucket": true}
	roots := slices.Clone(pairClosures)
	for _, publisher := range []string{"Publish", "Stage", "Note", "Forget"} {
		roots = append(roots, bodies[publisher]...)
	}
	via := map[string]string{}
	queue := slices.Clone(roots)
	from := make([]string, len(roots))
	for i, root := range roots {
		from[i] = fset.Position(root.Pos()).String()
	}
	for len(queue) > 0 {
		body, path := queue[0], from[0]
		queue, from = queue[1:], from[1:]
		for _, called := range calledNames(body) {
			if forbidden[called] {
				t.Errorf("%s calls %s, which the catch-up's own wait would deadlock on: reached from a pair-lock closure or the schema publisher (%s)", fset.Position(body.Pos()), called, path)
			}
			if _, seen := via[called]; !seen {
				via[called] = path
				// A name several types declare (Insert, write) cannot be resolved without types, and
				// following all of them reaches code that has nothing to do with the call: only a
				// name with one declaration is followed. A direct call is always seen.
				if len(bodies[called]) != 1 {
					continue
				}
				from = append(from, path+" -> "+called)
				queue = append(queue, bodies[called]...)
			}
		}
	}
	if len(pairClosures) < 10 {
		t.Fatalf("found only %d pair-lock closures: the scan no longer sees With and WithHeld", len(pairClosures))
	}
}
