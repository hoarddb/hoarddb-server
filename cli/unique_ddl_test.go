package cli

import (
	"strings"
	"testing"
)

// S-15 (index-parity-build.md): "<Field> <type> unique" in a create bucket
// body is a unique index, the same descriptor the indices option produces.

func TestScalarNoteDropsUniqueFields(t *testing.T) {
	declaration, err := parseDeclarationBody("{ Name string, Email string unique }")
	if err != nil {
		t.Fatal(err)
	}
	note := scalarNote(declaration.scalars)
	if !strings.Contains(note, "Name string") {
		t.Errorf("the note %q no longer lists Name string", note)
	}
	if strings.Contains(note, "Email") {
		t.Errorf("the note %q lists Email, which is enforced", note)
	}
}
