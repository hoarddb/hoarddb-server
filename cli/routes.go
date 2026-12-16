package cli

// tier says whether a statement has a --json form.
type tier int

const (
	// tierRest is a statement --json refuses with JSON_UNSUPPORTED.
	tierRest tier = iota
	// tierCore is a statement with a --json form.
	tierCore
)

// route is one row of the --json route table: a ring statement verb and whether --json runs it.
type route struct {
	Verb    string
	Tier    tier
	Example string
}

// coreVerbs are the statements that get a --json form, each with a Result: 12.3 gave the session family
// one, 12.4 the DDL family and describe bucket, and 13 the documents family. A verb joins this map only
// together with its Result (TestEveryCoreVerbHasAResult), because jsonPreflight lets exactly these verbs
// through. upsert is deliberately not in it.
var coreVerbs = map[string]bool{"use": true, "show databases": true, "show buckets": true, "describe bucket": true,
	"status": true, "create database": true, "alter database": true, "create bucket": true, "alter bucket": true, "drop bucket": true,
	"insert": true, "get": true, "list": true, "count": true, "update": true, "delete": true}

// routes has one row per ringForms verb, in grammar order. exit and quit have no row: Execute stops
// on them before routing. The example is the form's own headline example, not a second copy.
var routes = buildRoutes()

func buildRoutes() []route {
	rows := make([]route, 0, len(ringForms))
	for _, form := range ringForms {
		row := route{Verb: form.Verb, Tier: tierRest, Example: form.Examples[0].Text}
		if coreVerbs[form.Verb] {
			row.Tier = tierCore
		}
		rows = append(rows, row)
	}
	return rows
}

// lookupRoute returns the row for a statement verb.
func lookupRoute(verb string) (route, bool) {
	for _, row := range routes {
		if row.Verb == verb {
			return row, true
		}
	}
	return route{}, false
}
