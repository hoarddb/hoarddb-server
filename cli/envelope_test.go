package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// countingWriter records every Write call, so a test can tell one object per Write from an object
// split across calls or two objects joined in one.
type countingWriter struct{ writes []string }

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes = append(w.writes, string(p))
	return len(p), nil
}

// jsonRun runs the binary with --json against addr as root and returns the raw writes of stdout.
type jsonRunResult struct {
	status int
	stdout *countingWriter
	stderr string
}

func runJSONArgs(t *testing.T, args []string, stdin string, terminal bool) jsonRunResult {
	t.Helper()
	out := &countingWriter{}
	var errOut bytes.Buffer
	status := RunMain(Invocation{Args: args, Stdin: strings.NewReader(stdin), Stdout: out, Stderr: &errOut,
		StdinIsTerminal: terminal, Getenv: func(string) string { return "" }})
	return jsonRunResult{status: status, stdout: out, stderr: errOut.String()}
}

func jsonRunAgainst(t *testing.T, addr, stdin string, extra ...string) jsonRunResult {
	t.Helper()
	args := append([]string{"-insecure", "-address", addr, "-user", "root", "-password=" + u80RootPassword, "--json"}, extra...)
	return runJSONArgs(t, args, stdin, false)
}

// decodeObjects parses every Write of stdout as exactly one JSON object ending in a newline.
func decodeObjects(t *testing.T, out *countingWriter) []map[string]any {
	t.Helper()
	objects := make([]map[string]any, 0, len(out.writes))
	for i, write := range out.writes {
		if !strings.HasSuffix(write, "\n") || strings.Count(write, "\n") != 1 {
			t.Fatalf("write %d is not exactly one line: %q", i, write)
		}
		var object map[string]any
		if err := json.Unmarshal([]byte(write), &object); err != nil {
			t.Fatalf("write %d is not one JSON object: %v\n%q", i, err, write)
		}
		objects = append(objects, object)
	}
	return objects
}

func TestJSONFlagIsRegistered(t *testing.T) {
	fs := flag.NewFlagSet("hoarddb", flag.ContinueOnError)
	registerGlobalFlags(fs)
	if fs.Lookup("json") == nil {
		t.Fatal("--json is not a global flag")
	}
}

// TestJSONRefusedInteractive: a terminal with no statement source cannot produce a script-facing
// format, so it is refused before anything is read or written to stdout.
func TestJSONRefusedInteractive(t *testing.T) {
	got := runJSONArgs(t, []string{"--json"}, "", true)
	if got.status != ExitUsage {
		t.Fatalf("status %d, want %d; stderr %q", got.status, ExitUsage, got.stderr)
	}
	if len(got.stdout.writes) != 0 {
		t.Fatalf("stdout must stay empty, got %q", got.stdout.writes)
	}
	for _, want := range []string{"--json", "-c", "-f"} {
		if !strings.Contains(got.stderr, want) {
			t.Errorf("the refusal does not name %s: %q", want, got.stderr)
		}
	}
}

// TestJSONPipedStdinIsASource: piped stdin with no -c or -f is read as `-f -`, so the lines get
// the origin stdin:<line> and the run is one-shot.
func TestJSONPipedStdinIsASource(t *testing.T) {
	addr := u52LiveServer(t)
	got := jsonRunAgainst(t, addr, "\nshow databases\n")
	objects := decodeObjects(t, got.stdout)
	if len(objects) != 1 {
		t.Fatalf("want one object, got %d (status %d, stderr %q)", len(objects), got.status, got.stderr)
	}
	if objects[0]["origin"] != "stdin:2" || objects[0]["index"] != float64(1) {
		t.Fatalf("index/origin = %v/%v, want 1/stdin:2: %v", objects[0]["index"], objects[0]["origin"], objects[0])
	}
}

// TestJSONLinesEncoding (T29): one Write per object, newline terminated, and no HTML escaping.
func TestJSONLinesEncoding(t *testing.T) {
	var out countingWriter
	obj := envelopeObject{FormatVersion: 1, Index: 1, Origin: "-c", OK: false,
		Error: &errorBody{Class: "usage", Code: "X", Message: "a <b> & c"}}
	if err := writeObject(&out, nil, obj); err != nil {
		t.Fatal(err)
	}
	if len(out.writes) != 1 {
		t.Fatalf("one object took %d writes", len(out.writes))
	}
	if strings.Contains(out.writes[0], `\u003c`) || !strings.Contains(out.writes[0], "a <b> & c") {
		t.Fatalf("HTML was escaped: %q", out.writes[0])
	}
	got := jsonRunAgainst(t, u52LiveServer(t), "", "-c", "show databases", "-c", "show databases", "--continue-on-error")
	if n := len(decodeObjects(t, got.stdout)); n != 2 {
		t.Fatalf("two statements gave %d objects/writes: %q", n, got.stdout.writes)
	}
}

func TestEnvelopeFieldsAlwaysPresent(t *testing.T) {
	got := jsonRunAgainst(t, u52LiveServer(t), "", "-c", "describe bucket B in app")
	objects := decodeObjects(t, got.stdout)
	if len(objects) != 1 {
		t.Fatalf("got %d objects", len(objects))
	}
	for _, key := range []string{"format_version", "index", "origin", "ok", "elapsed_ms"} {
		if _, present := objects[0][key]; !present {
			t.Errorf("field %q is missing: %v", key, objects[0])
		}
	}
	if objects[0]["format_version"] != float64(1) {
		t.Errorf("format_version = %v, want 1", objects[0]["format_version"])
	}
	failure, ok := objects[0]["error"].(map[string]any)
	if !ok {
		t.Fatalf("a failed object has no error body: %v", objects[0])
	}
	for _, key := range []string{"class", "code", "message"} {
		if s, _ := failure[key].(string); s == "" {
			t.Errorf("error.%s is empty: %v", key, failure)
		}
	}
	if _, present := objects[0]["result"]; present {
		t.Errorf("a failed object carries a result: %v", objects[0])
	}
}

// TestEnvelopeErrorFromRingError: the class and code are read from the RingError, never guessed
// from its text.
func TestEnvelopeErrorFromRingError(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		class     string
		code      string
		wantsWire bool
	}{
		{"not found", &RingError{Code: "NOT_FOUND", Message: "m", Exit: ExitRefused}, "refused", "NOT_FOUND", false},
		{"exists", &RingError{Code: "DOCUMENT_EXISTS", Message: "m", Exit: ExitRefused}, "refused", "DOCUMENT_EXISTS", false},
		{"parse in Execute", &RingError{Code: "PARSE_ERROR", Message: "m", Exit: ExitRefused}, "refused", "PARSE_ERROR", false},
		{"parse in pre-flight", &RingError{Code: "PARSE_ERROR", Message: "m", Exit: ExitUsage}, "usage", "PARSE_ERROR", false},
		{"local refusal", &RingError{Message: "m", Exit: ExitRefused}, "refused", "REFUSED", false},
		{"unknown frame", &RingError{Message: "m", Exit: ExitUnavailable}, "unavailable", "UNAVAILABLE", false},
		{"connect", &RingError{Message: "m", Exit: ExitConnect}, "connect", "CONNECT_FAILED", false},
		{"auth", &RingError{Message: "m", Exit: ExitAuth}, "auth", "AUTH_FAILED", false},
		{"unsupported", &JSONUnsupportedError{Verb: "show users"}, "usage", "JSON_UNSUPPORTED", false},
		{"wrapped", errors.Join(errors.New("x"), &RingError{Code: "NOT_FOUND", Message: "m", Exit: ExitRefused}), "refused", "NOT_FOUND", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := envelopeError(tc.err)
			if body.Class != tc.class || body.Code != tc.code {
				t.Fatalf("got class %q code %q, want %q %q", body.Class, body.Code, tc.class, tc.code)
			}
			if body.Message == "" {
				t.Fatal("the message is empty")
			}
		})
	}
	if body := envelopeError(&RingError{Code: "NOT_FOUND", Message: "m", Exit: ExitRefused, Err: errors.New("x")}); body.WireCode != nil {
		t.Errorf("a RingError with no driver refusal carries wire_code %d", *body.WireCode)
	}
}

// ringErrorExitExprs are the Exit expressions that are not a named constant and are known to carry a
// failure: a RingError that already exists, and the driver's own mapping of a refusal code.
var ringErrorExitExprs = map[string]bool{"failed.Exit": true, "refusal.Code.Exit()": true, "refusalCode.Exit()": true}

// ringErrorExitVarFuncs are the functions whose `exit` variable is known to be a failure: raised from zero
// by newInvocationError, and ringConnectExit's result (ExitAuth or ExitConnect) in the member dial.
var ringErrorExitVarFuncs = map[string]bool{"newInvocationError": true, "wordMemberDialRefusal": true}

// TestEnvelopeErrorNeverUnclassified checks every RingError construction site in the package by
// syntax: no new(RingError), no variable of the type, and every literal is keyed with an Exit that
// is a failure constant (not ExitOK or ExitAccountsAwaiting, which have no class), one of the two
// mapped expressions above, or the exit parameter of newInvocationError, which raises a zero.
// Then every failure exit in the table gets a class and a code.
func TestEnvelopeErrorNeverUnclassified(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	sites := 0
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		parsed, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range parsed.Decls {
			function, isFunc := decl.(*ast.FuncDecl)
			enclosing := ""
			if isFunc {
				enclosing = function.Name.Name
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				switch node := n.(type) {
				case *ast.CallExpr:
					if ident, ok := node.Fun.(*ast.Ident); ok && ident.Name == "new" && len(node.Args) == 1 {
						if arg, ok := node.Args[0].(*ast.Ident); ok && arg.Name == "RingError" {
							t.Errorf("%s: new(RingError) has no Exit; build the literal with one", fset.Position(node.Pos()))
						}
					}
				case *ast.ValueSpec:
					if ident, ok := node.Type.(*ast.Ident); ok && ident.Name == "RingError" {
						t.Errorf("%s: a RingError variable starts with Exit 0; build the literal with one", fset.Position(node.Pos()))
					}
				case *ast.CompositeLit:
					ident, ok := node.Type.(*ast.Ident)
					if !ok || ident.Name != "RingError" {
						return true
					}
					sites++
					var exit ast.Expr
					for _, elt := range node.Elts {
						if kv, ok := elt.(*ast.KeyValueExpr); ok {
							if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "Exit" {
								exit = kv.Value
							}
						}
					}
					if exit == nil {
						t.Errorf("%s: a RingError literal without Exit would reach a script as exit 0", fset.Position(node.Pos()))
						return true
					}
					if !ringErrorExitIsFailure(exit, enclosing) {
						t.Errorf("%s: Exit %s is not a failure constant, a mapped expression, or newInvocationError's raised parameter", fset.Position(node.Pos()), types.ExprString(exit))
					}
				}
				return true
			})
		}
	}
	if sites < 20 {
		t.Fatalf("found %d RingError literals, the walk is not looking at the package", sites)
	}
	for _, row := range exitTable {
		if row.Class == "" {
			continue
		}
		body := envelopeError(&RingError{Message: "m", Exit: row.Code})
		if body.Class != row.Class || body.Code == "" || body.Code == "UNCLASSIFIED" {
			t.Errorf("exit %d gives class %q code %q", row.Code, body.Class, body.Code)
		}
	}
	// The behaviour the syntax check cannot see: a zero exit still gets a class.
	if body := envelopeError(&RingError{Message: "m"}); body.Class == "" || body.Code == "" {
		t.Errorf("a RingError with Exit 0 has class %q code %q", body.Class, body.Code)
	}
}

// ringErrorExitIsFailure reports whether an Exit expression is acceptable at a literal.
func ringErrorExitIsFailure(exit ast.Expr, enclosing string) bool {
	if ident, ok := exit.(*ast.Ident); ok {
		switch {
		case ident.Name == "ExitOK" || ident.Name == "ExitAccountsAwaiting":
			return false
		case strings.HasPrefix(ident.Name, "Exit"):
			return true
		case ident.Name == "exit":
			return ringErrorExitVarFuncs[enclosing]
		}
		return false
	}
	return ringErrorExitExprs[types.ExprString(exit)]
}

// TestInvocationLevelErrorsAreIndexZero: a failure that belongs to no statement is one object at
// index 0 with origin invocation on stdout, and the plain-text line stays on stderr (owner decision
// 1), with the exit code unchanged.
func TestInvocationLevelErrorsAreIndexZero(t *testing.T) {
	live := u52LiveServer(t)
	dead, _ := reserveLoopbackPort()
	cases := []struct {
		name   string
		run    func() jsonRunResult
		status int
		class  string
	}{
		{"dead listener", func() jsonRunResult { return jsonRunAgainst(t, dead, "", "-c", "show databases") }, ExitConnect, "connect"},
		{"wrong password", func() jsonRunResult {
			return runJSONArgs(t, []string{"-insecure", "-address", live, "-user", "root", "-password=wrong-password-x", "--json", "-c", "show databases"}, "", false)
		}, ExitAuth, "auth"},
		{"bad --db", func() jsonRunResult { return jsonRunAgainst(t, live, "", "--db", "nodb", "-c", "show databases") }, ExitRefused, "refused"},
		{"pre-flight refusal", func() jsonRunResult { return jsonRunAgainst(t, live, "", "-f", "-", "-f", "-") }, ExitUsage, "usage"},
		{"no statement", func() jsonRunResult { return jsonRunAgainst(t, live, "\n\n") }, ExitUsage, "usage"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.run()
			if got.status != tc.status {
				t.Fatalf("status %d, want %d; stderr %q", got.status, tc.status, got.stderr)
			}
			objects := decodeObjects(t, got.stdout)
			if len(objects) != 1 {
				t.Fatalf("want one object, got %d", len(objects))
			}
			object := objects[0]
			if object["index"] != float64(0) || object["origin"] != "invocation" || object["ok"] != false {
				t.Fatalf("not an invocation-level object: %v", object)
			}
			failure, _ := object["error"].(map[string]any)
			if failure["class"] != tc.class {
				t.Errorf("class %v, want %q: %v", failure["class"], tc.class, failure)
			}
			if strings.TrimSpace(got.stderr) == "" {
				t.Error("the plain-text line vanished from stderr")
			}
		})
	}
}

// TestJSONParseExitCodesArePinned (owner decision 2): the pre-flight parse failure of a one-shot
// run exits 1 and names the statement; a parse failure inside Execute exits 2. Both are kept.
func TestJSONParseExitCodesArePinned(t *testing.T) {
	got := jsonRunAgainst(t, u52LiveServer(t), "", "-c", "show databases", "-c", "this is not a statement")
	if got.status != ExitUsage {
		t.Fatalf("pre-flight parse failure exits %d, want %d", got.status, ExitUsage)
	}
	objects := decodeObjects(t, got.stdout)
	if len(objects) != 1 || objects[0]["index"] != float64(2) || objects[0]["origin"] != "-c#2" {
		t.Fatalf("the object must name statement 2 (-c#2): %v", objects)
	}
	failure, _ := objects[0]["error"].(map[string]any)
	if failure["class"] != "usage" || failure["code"] != "PARSE_ERROR" {
		t.Fatalf("pre-flight parse error body: %v", failure)
	}

	session := NewRingSession(nil)
	_, err := session.Execute(context.Background(), "this is not a statement")
	var failed *RingError
	if !errors.As(err, &failed) || failed.Exit != ExitRefused || failed.Code != "PARSE_ERROR" {
		t.Fatalf("a parse failure inside Execute must be exit %d PARSE_ERROR, got %v", ExitRefused, err)
	}
	if body := envelopeError(err); body.Class != "refused" || body.Code != "PARSE_ERROR" {
		t.Fatalf("its envelope error is %+v", body)
	}
}

// TestEnvelopeNeverPrintsSecrets (T13 sibling): a credential that reaches the text of an error, in
// any of its spellings, never reaches stdout or stderr.
func TestEnvelopeNeverPrintsSecrets(t *testing.T) {
	canaries := []string{`canary-pass-9<&>"x\y`, "canary-line-one-aaaa\ncanary-line-two-bbbb", "ünï-canary-4242"}
	secrets := newSecretSet()
	for _, canary := range canaries {
		secrets.Add(canary)
	}
	for _, canary := range canaries {
		quoted, _ := json.Marshal(canary)
		for _, spelling := range []string{canary, string(quoted), strings.Trim(string(quoted), `"`)} {
			var out countingWriter
			body := envelopeError(&RingError{Code: "NOT_FOUND", Message: "server said " + spelling, Exit: ExitRefused})
			if err := writeObject(&out, secrets, envelopeObject{FormatVersion: 1, Index: 1, Origin: "-c", Error: &body}); err != nil {
				t.Fatal(err)
			}
			if len(out.writes) != 1 || !json.Valid([]byte(out.writes[0])) {
				t.Fatalf("not one valid object: %q", out.writes)
			}
			assertNoCanary(t, "envelope", out.writes[0], canaries)
		}
	}

	// End to end: the login password echoed by a parse error must not appear on either stream.
	got := runJSONArgs(t, []string{"-insecure", "-address", u52LiveServer(t), "-user", "root", "-password=" + u80RootPassword, "--json",
		"-c", "show databases", "-c", "show " + u80RootPassword}, "", false)
	all := strings.Join(got.stdout.writes, "") + got.stderr
	assertNoCanary(t, "run", all, []string{u80RootPassword})
	if len(got.stdout.writes) == 0 || !strings.Contains(strings.Join(got.stdout.writes, ""), redactedMark) {
		t.Fatalf("the parse error must reach stdout redacted, got %q", got.stdout.writes)
	}
}

func assertNoCanary(t *testing.T, where, text string, canaries []string) {
	t.Helper()
	for _, canary := range canaries {
		quoted, _ := json.Marshal(canary)
		for _, form := range []string{canary, string(quoted), strings.Trim(string(quoted), `"`)} {
			if strings.Contains(text, form) {
				t.Errorf("%s leaks %q:\n%s", where, form, text)
			}
		}
	}
}

// TestVersionStaysOutOfJSON (owner decision 3): --version is a flag, so it prints its plain line
// even beside --json.
func TestVersionStaysOutOfJSON(t *testing.T) {
	got := runJSONArgs(t, []string{"--json", "--version"}, "", true)
	if got.status != ExitOK || len(got.stdout.writes) != 1 || json.Valid([]byte(got.stdout.writes[0])) {
		t.Fatalf("status %d stdout %q", got.status, got.stdout.writes)
	}
}

// TestWriteObjectAlwaysValidJSON: whatever the message holds, the line is one valid object.
func TestWriteObjectAlwaysValidJSON(t *testing.T) {
	secrets := newSecretSet()
	secrets.Add("format_version")
	secrets.Add(`"ok":false`)
	for _, message := range []string{"", "plain", "a\x00b\xffc", "line1\nline2", `quote " and \ slash`, "format_version"} {
		var out bytes.Buffer
		body := envelopeError(&RingError{Message: message, Exit: ExitRefused})
		if err := writeObject(&out, secrets, envelopeObject{FormatVersion: 1, Index: 1, Origin: "-c", Error: &body}); err != nil {
			t.Fatal(err)
		}
		if !json.Valid(out.Bytes()) || bytes.Count(out.Bytes(), []byte("\n")) != 1 {
			t.Errorf("message %q gave %q", message, out.String())
		}
	}
	if err := writeObject(io.Discard, nil, envelopeObject{}); err != nil {
		t.Fatal(err)
	}
	_ = os.Stdout
}
