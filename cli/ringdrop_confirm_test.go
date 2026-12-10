package cli

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"
)

// TestDropBucketSendsTheStatementsOwnNameAsItsConfirm: the REPL fills no prompt and no second
// word; the name argument the human typed is what goes to the server as the confirmation, for
// a selected database, for `in <db>`, and for a piped script. The name is sent as typed, not
// folded or trimmed, so a name that differs from the bucket's is the server's to refuse.
func TestDropBucketSendsTheStatementsOwnNameAsItsConfirm(t *testing.T) {
	session, fake := u52Session()
	if _, err := u52Run(session, "create database app", "create database shop", "use app",
		"create bucket User { Name string }", "create bucket Order in shop { Total int }", "create bucket Photo { Name string }"); err != nil {
		t.Fatal(err)
	}
	if _, err := u52Run(session, "drop bucket User", "drop bucket Order in shop"); err != nil {
		t.Fatal(err)
	}
	want := []string{"app.User confirm=User", "shop.Order confirm=Order"}
	if !slices.Equal(fake.dropConfirms, want) {
		t.Fatalf("the drops were sent as %q, want %q", fake.dropConfirms, want)
	}
	// A name typed in another case is sent as typed; the fake finds no such bucket, as the server would.
	if _, err := u52Run(session, "drop bucket photo"); err == nil {
		t.Fatal("a drop of a name that is not there succeeded")
	}
	if got := fake.dropConfirms[len(fake.dropConfirms)-1]; got != "app.photo confirm=photo" {
		t.Fatalf("a mistyped name was sent as %q, want it as typed", got)
	}

	piped, pipedFake := u52Session()
	var out, errOut bytes.Buffer
	script := "create database app\nuse app\ncreate bucket User { Name string }\ndrop bucket User\n"
	if code := piped.RunPiped(context.Background(), strings.NewReader(script), &out, &errOut); code != 0 {
		t.Fatalf("piped run exited %d: %s", code, errOut.String())
	}
	if !slices.Equal(pipedFake.dropConfirms, []string{"app.User confirm=User"}) {
		t.Fatalf("a piped drop was sent as %q, want the name it carries", pipedFake.dropConfirms)
	}
}

// TestTheDropBucketHelpSaysWhoChecksTheName: the help page no longer promises a bare drop; it
// says the name typed is sent to the server as the confirmation and that the server refuses a
// drop whose confirmation is not the bucket's name, so a developer reading the page at 3am knows
// a program must pass the name too. The two sentences are matched whole (white space folded,
// the page wraps), so a page that only says "no confirmation prompt" does not pass.
func TestTheDropBucketHelpSaysWhoChecksTheName(t *testing.T) {
	session, _ := u52Session()
	got, err := u52Run(session, "help drop bucket")
	if err != nil {
		t.Fatal(err)
	}
	page := strings.Join(strings.Fields(got), " ")
	for _, want := range []string{"sent to the server as the confirmation", "refuses a drop whose confirmation is not the bucket's name"} {
		if !strings.Contains(page, want) {
			t.Errorf("the drop bucket help page lacks %q:\n%s", want, got)
		}
	}
}
