package cli

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

// TestRedactObjectAloneProtectsEveryString: the field layer, called on its own, removes a value from the
// origin, the code and the message.
func TestRedactObjectAloneProtectsEveryString(t *testing.T) {
	secrets := newSecretSet()
	secrets.Add("origin-secret-77")
	secrets.Add("code-secret-7788")
	secrets.Add("message-secret-99")
	got := redactObject(secrets, envelopeObject{Origin: "origin-secret-77:3",
		Error: &errorBody{Code: "code-secret-7788", Message: "echo message-secret-99 end"}})
	for _, text := range []string{got.Origin, got.Error.Code, got.Error.Message} {
		if strings.Contains(text, "secret-") {
			t.Errorf("the field layer left %q", text)
		}
	}
}

// TestRedactLineAloneProtectsTheEncodedLine: the line layer, called on its own, removes a value in
// each spelling the encoder can give it.
func TestRedactLineAloneProtectsTheEncodedLine(t *testing.T) {
	secrets := newSecretSet()
	secrets.Add(`line-secret"<&>\9`)
	line, err := encodeObject(envelopeObject{Origin: "-c", Error: &errorBody{Message: `a line-secret"<&>\9 b`}})
	if err != nil {
		t.Fatal(err)
	}
	if got := redactLine(secrets, line); bytes.Contains(got, []byte("line-secret")) {
		t.Errorf("the line layer left %q", got)
	}
}

// TestLineLayerIsTheOnlyDefenceForStructure: a protected value that exists only once the object is
// encoded (here a piece of the object's own syntax) is caught by the line layer alone, and the damaged
// line is replaced by the fixed object. Without the line layer the value is printed.
func TestLineLayerIsTheOnlyDefenceForStructure(t *testing.T) {
	secrets := newSecretSet()
	secrets.Add(`"class":"usage"`)
	var out bytes.Buffer
	body := envelopeError(&RingError{Code: "PARSE_ERROR", Message: "m", Exit: ExitUsage})
	if err := writeObject(&out, secrets, envelopeObject{FormatVersion: 1, Index: 1, Origin: "-c", Error: &body}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), `"class":"usage"`) || !strings.Contains(out.String(), "OUTPUT_WITHHELD") {
		t.Fatalf("the encoded value was printed: %q", out.String())
	}
}

// TestFieldLayerBeforeCapLeavesNoPrefix: a value that straddles the cut is replaced whole before the
// cut, so no prefix of it survives. Redacting only after the cut would print its first bytes.
func TestFieldLayerBeforeCapLeavesNoPrefix(t *testing.T) {
	secret := "Zq9#xW2$mK7!pL4&nR"
	secrets := newSecretSet()
	secrets.Add(secret)
	message := strings.Repeat("a", envelopeTextCap-13) + secret + " tail"
	var out bytes.Buffer
	if err := writeObject(&out, secrets, envelopeObject{FormatVersion: 1, Index: 1, Origin: "-c",
		Error: &errorBody{Class: "usage", Code: "X", Message: message}}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), secret[:6]) {
		t.Fatalf("a prefix of the value survived the cut: %q", out.String())
	}
}

// TestOriginNamedLikeAPasswordIsRedacted: a statement file whose path is the password still cannot print it.
func TestOriginNamedLikeAPasswordIsRedacted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "statements.hql")
	if err := os.WriteFile(path, []byte("this is not a statement\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOARDDB_ROOT_PASSWORD", "login-pass-unrelated")
	got := runJSONWith(t, nil, "", "-insecure", "-address", "127.0.0.1:1", "-user", "root", "-password="+path, "--json", "-f", path)
	if len(got.stdout.writes) != 1 {
		t.Fatalf("got %q", got.stdout.writes)
	}
	assertNoCanary(t, "stdout", got.stdout.writes[0], []string{path})
}

// TestWriteObjectCallsBothLayers: the two layers overlap on ordinary input, so a deleted call would pass
// every behavioural test; this fails when writeObject stops calling either, or the cap.
func TestWriteObjectCallsBothLayers(t *testing.T) {
	parsed, err := parser.ParseFile(token.NewFileSet(), "envelope.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	called := map[string]bool{}
	for _, decl := range parsed.Decls {
		if function, ok := decl.(*ast.FuncDecl); ok && function.Name.Name == "writeObject" {
			ast.Inspect(function, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if ident, ok := call.Fun.(*ast.Ident); ok {
						called[ident.Name] = true
					}
				}
				return true
			})
		}
	}
	for _, want := range []string{"redactObject", "capObject", "redactLine", "wellFormedObject"} {
		if !called[want] {
			t.Errorf("writeObject does not call %s", want)
		}
	}
}

func TestCapTextKeepsCharactersWhole(t *testing.T) {
	if got := capText("short"); got != "short" {
		t.Fatalf("a short text changed: %q", got)
	}
	long := strings.Repeat("é", envelopeTextCap)
	got := capText(long)
	if len(got) > envelopeTextCap || !utf8.ValidString(got) || !strings.HasSuffix(got, envelopeEllipsis) {
		t.Fatalf("len %d valid %v suffix %q", len(got), utf8.ValidString(got), got[len(got)-4:])
	}
}

// TestInvocationErrorRaisesAZeroExit: a failure built with exit 0 must not reach a script as success.
func TestInvocationErrorRaisesAZeroExit(t *testing.T) {
	if failed := newInvocationError("m", ExitOK); failed.Exit == ExitOK {
		t.Fatal("exit 0 survived")
	}
	if failed := newInvocationError("m", ExitConnect); failed.Exit != ExitConnect {
		t.Fatalf("exit changed to %d", failed.Exit)
	}
}
