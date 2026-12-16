package cli

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
)

// TestExitTableHasOneRowPerNumber checks the table's own integrity: nine codes,
// 0 to 8, each defined once and in order, every named class unique, and every
// exported constant equal to the row that carries its meaning.
func TestExitTableHasOneRowPerNumber(t *testing.T) {
	wantCodes := []int{ExitOK, ExitUsage, ExitRefused, ExitPartial, ExitInterrupted, ExitAccountsAwaiting, ExitConnect, ExitAuth, ExitUnavailable}
	if len(exitTable) != len(wantCodes) {
		t.Fatalf("exitTable has %d rows, want %d (one per code 0 to 8)", len(exitTable), len(wantCodes))
	}
	seenClass := map[string]int{}
	for i, row := range exitTable {
		if row.Code != wantCodes[i] || row.Code != i {
			t.Errorf("row %d is code %d, want %d: the table is 0 to 8 in order", i, row.Code, wantCodes[i])
		}
		if strings.TrimSpace(row.Meaning) == "" {
			t.Errorf("code %d has no meaning", row.Code)
		}
		if row.Class == "" {
			continue
		}
		if other, dup := seenClass[row.Class]; dup {
			t.Errorf("class %q names both %d and %d", row.Class, other, row.Code)
		}
		seenClass[row.Class] = row.Code
	}

	wantClasses := map[int]string{
		ExitUsage: "usage", ExitRefused: "refused", ExitPartial: "partial", ExitInterrupted: "interrupted",
		ExitConnect: "connect", ExitAuth: "auth", ExitUnavailable: "unavailable",
	}
	for code, want := range wantClasses {
		if got, defined := ExitClass(code); !defined || got != want {
			t.Errorf("ExitClass(%d) = %q, %v; want %q, true", code, got, defined, want)
		}
	}
	for _, code := range []int{ExitOK, ExitAccountsAwaiting} {
		if got, defined := ExitClass(code); !defined || got != "" {
			t.Errorf("ExitClass(%d) = %q, %v; want an empty class that is still defined", code, got, defined)
		}
	}
	for _, undefined := range []int{-1, 9, 255} {
		if _, defined := ExitClass(undefined); defined {
			t.Errorf("ExitClass(%d) reports a code the table does not define", undefined)
		}
	}
}

// verbReturnSets is the subset of the exit table each entry point returns
// (build doc Part 2 step 4). Parts 8b and 10 add the check that a run of the
// entry point really returns only numbers from its subset; this test pins the
// subsets themselves, and that they come from the one table.
var verbReturnSets = map[string][]int{
	"dump":     {ExitOK, ExitUsage, ExitRefused, ExitPartial, ExitInterrupted, ExitConnect, ExitAuth, ExitUnavailable},
	"restore":  {ExitOK, ExitUsage, ExitRefused, ExitPartial, ExitInterrupted, ExitAccountsAwaiting, ExitConnect, ExitAuth, ExitUnavailable},
	"ingest":   {ExitOK, ExitUsage, ExitRefused, ExitPartial, ExitInterrupted, ExitConnect, ExitAuth, ExitUnavailable},
	"one-shot": {ExitOK, ExitUsage, ExitRefused, ExitInterrupted, ExitConnect, ExitAuth, ExitUnavailable},
}

// TestOneShotAndVerbsShareOneExitTable (T26, part 1) checks that every entry
// point's return set is drawn from the one table, and that no file in this
// package still declares a private exit constant beside it.
func TestOneShotAndVerbsShareOneExitTable(t *testing.T) {
	for entryPoint, codes := range verbReturnSets {
		seen := map[int]bool{}
		for _, code := range codes {
			if _, defined := ExitClass(code); !defined {
				t.Errorf("%s returns %d, which the exit table does not define", entryPoint, code)
			}
			if seen[code] {
				t.Errorf("%s lists %d twice", entryPoint, code)
			}
			seen[code] = true
		}
		if entryPoint == "one-shot" {
			for _, never := range []int{ExitPartial, ExitAccountsAwaiting} {
				if seen[never] {
					t.Errorf("a one-shot run returns %d, which spec §6.2 reserves for the verbs", never)
				}
			}
		}
		if entryPoint != "restore" && seen[ExitAccountsAwaiting] {
			t.Errorf("%s returns %d, which only restore may", entryPoint, ExitAccountsAwaiting)
		}
	}

	privateExitNames := privateExitConstants(t)
	if len(privateExitNames) > 0 {
		t.Errorf("exit numbers are defined in exitcodes.go only, but these package-level names look like private exit constants: %v", privateExitNames)
	}
}

// privateExitConstants parses the package's non-test files and returns
// package-level constants or variables that are initialised from an integer
// literal, whose name contains "exit" (any case), and which are not in
// exitcodes.go. Sentinel errors such as ErrExit are not numbers and are ignored. It is how "one file, one set of names" is
// enforced instead of promised.
func privateExitConstants(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("listing the package's files: %v", err)
	}
	var offenders []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") || file == "exitcodes.go" {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", file, err)
		}
		for _, decl := range parsed.Decls {
			general, ok := decl.(*ast.GenDecl)
			if !ok || (general.Tok != token.CONST && general.Tok != token.VAR) {
				continue
			}
			for _, spec := range general.Specs {
				valueSpec := spec.(*ast.ValueSpec)
				if !hasIntegerLiteral(valueSpec.Values) {
					continue
				}
				for _, name := range valueSpec.Names {
					if strings.Contains(strings.ToLower(name.Name), "exit") {
						offenders = append(offenders, file+":"+name.Name)
					}
				}
			}
		}
	}
	sort.Strings(offenders)
	return offenders
}

func hasIntegerLiteral(values []ast.Expr) bool {
	for _, value := range values {
		if literal, ok := value.(*ast.BasicLit); ok && literal.Kind == token.INT {
			return true
		}
	}
	return false
}

// deadListenerAddress is a loopback address nothing listens on: it binds a port
// and releases it, so a dial to it is refused at once.
func deadListenerAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("binding a loopback port: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("releasing %s: %v", address, err)
	}
	return address
}

// TestVerbReturnSetsAreInsideTheTable (T26, part 2) runs dump, restore and
// ingest through RunMain with an Invocation of buffers, and checks that each run
// returns the number the case expects and that the number is in the verb's
// subset of the exit table. No os.Stdout or os.Stderr is used. Exit 4 is not
// driven here: it needs a server to be interrupted mid-run, and
// TestDumpInterruptRemovesThePartialFile and TestVerbStopContextFollowsSignals
// cover it.
func TestVerbReturnSetsAreInsideTheTable(t *testing.T) {
	deadAddress := deadListenerAddress(t)
	workDir := t.TempDir()
	emptyBSON := filepath.Join(workDir, "users.bson")
	if err := os.WriteFile(emptyBSON, nil, 0o600); err != nil {
		t.Fatalf("writing %s: %v", emptyBSON, err)
	}

	cases := []struct {
		name string
		verb string
		args []string
		want int
	}{
		{"dump help", "dump", []string{"-h"}, ExitOK},
		{"restore help", "restore", []string{"-h"}, ExitOK},
		{"ingest help", "ingest", []string{"-h"}, ExitOK},
		{"dump bad flag", "dump", []string{"--no-such-flag"}, ExitUsage},
		{"restore bad flag", "restore", []string{"--no-such-flag"}, ExitUsage},
		{"ingest bad flag", "ingest", []string{"--no-such-flag"}, ExitUsage},
		{"dump dead listener", "dump", []string{"--address", deadAddress, "--insecure", "--user", "root", "--password", "secret", "--out", filepath.Join(workDir, "a.hoarddump")}, ExitConnect},
		{"ingest dead listener", "ingest", []string{emptyBSON, "--into", "app.users", "--address", deadAddress, "--insecure", "--user", "root", "--password", "secret"}, ExitConnect},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := RunMain(Invocation{
				Args:   append([]string{testCase.verb}, testCase.args...),
				Stdin:  strings.NewReader(""),
				Stdout: &stdout,
				Stderr: &stderr,
				Getenv: func(string) string { return "" },
			})
			if code != testCase.want {
				t.Errorf("%s: exit %d, want %d\nstdout: %s\nstderr: %s", testCase.name, code, testCase.want, stdout.String(), stderr.String())
			}
			if !slices.Contains(verbReturnSets[testCase.verb], code) {
				t.Errorf("%s returned %d, which is outside its subset %v of the exit table", testCase.verb, code, verbReturnSets[testCase.verb])
			}
			if testCase.want == ExitOK && stdout.Len()+stderr.Len() == 0 {
				t.Errorf("%s printed nothing to the Invocation's streams: it wrote to the process's own", testCase.name)
			}
		})
	}
}
