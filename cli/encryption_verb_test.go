package cli

import (
	"bytes"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/server"
)

// sealedEncryptionReport is what a sealed node sends.
func sealedEncryptionReport() *server.HealthEncryption {
	return &server.HealthEncryption{
		Mode: "require", Keystore: "keyfile", Sealed: true,
		KEKKid: "1a2b3c4d", NodeMasterKid: "5e6f7a8b",
		NotSealed: []string{"membership.json: peer addresses", "dumps: written in plaintext whatever the mode"},
	}
}

// TestEncryptionVerbPrintsEachState: sealed, plaintext, a node configured to
// seal whose files do not show it, and a server too old to say. Every form
// says what to do next (AGENTS.md rule 3) and none prints a key.
func TestEncryptionVerbPrintsEachState(t *testing.T) {
	for _, tc := range []struct {
		name   string
		report *server.HealthEncryption
		want   []string
		absent []string
	}{
		{"sealed", sealedEncryptionReport(),
			[]string{"ENCRYPTION AT REST", "Sealed:       yes", "Mode:         require", "Keystore:     keyfile",
				"KEK kid:      1a2b3c4d", "Node master:  5e6f7a8b", "membership.json: peer addresses", "dumps: written in plaintext"},
			[]string{"NOT SEALED"}},
		{"plaintext", &server.HealthEncryption{Mode: "off", Keystore: "off", NotSealed: []string{"dumps: written in plaintext whatever the mode"}},
			[]string{"Sealed:       no", "Mode:         off", "fresh data directory", "hoarddb dump"},
			[]string{"KEK kid", "NOT SEALED"}},
		{"configured but not confirmed", &server.HealthEncryption{Mode: "require", Keystore: "keyfile", Problem: "table 7 has KeyID == 0"},
			[]string{"Sealed:       NO", "configured to be sealed", "table 7 has KeyID == 0", "Do not rely on"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var terminal bytes.Buffer
			h := NewCommandHandler(&terminal, false)
			h.printEncryption(tc.report)
			for _, want := range tc.want {
				if !strings.Contains(terminal.String(), want) {
					t.Errorf("encryption output lacks %q:\n%s", want, terminal.String())
				}
			}
			for _, absent := range tc.absent {
				if strings.Contains(terminal.String(), absent) {
					t.Errorf("encryption output contains %q:\n%s", absent, terminal.String())
				}
			}
		})
	}
}

// TestPrintEncryptionProblemNamesAlteredBeforeStart: the Problem branch also
// covers a store whose files were altered before this start, so its sentence
// must name that case instead of asserting the store changed after it opened.
// BUG-0322.
func TestPrintEncryptionProblemNamesAlteredBeforeStart(t *testing.T) {
	var terminal bytes.Buffer
	h := NewCommandHandler(&terminal, false)
	h.printEncryption(&server.HealthEncryption{Mode: "require", Keystore: "keyfile", Problem: "table 7 has KeyID == 0"})
	output := terminal.String()
	if !strings.Contains(output, "its files were altered before this start") {
		t.Errorf("the encryption problem does not name a store altered before start:\n%s", output)
	}
	if strings.Contains(output, "changed after it opened or the check could not read it") {
		t.Errorf("the encryption problem still claims the store changed after it opened:\n%s", output)
	}
}

// TestEncryptionVerbOlderServer: a server that sends no report is not called
// plaintext; the verb says it cannot tell.
func TestEncryptionVerbOlderServer(t *testing.T) {
	var terminal bytes.Buffer
	h := NewCommandHandler(&terminal, false)
	h.printEncryption(nil)
	if !strings.Contains(terminal.String(), "does not report") || strings.Contains(terminal.String(), "Sealed:") {
		t.Errorf("an older server's encryption output = %q, want a statement that it does not report", terminal.String())
	}
}

// TestEncryptionVerbParses: the word is a global command.
func TestEncryptionVerbParses(t *testing.T) {
	cmd, err := ParseCommand("encryption")
	if err != nil || cmd.Type != "global" || cmd.Method != "encryption" {
		t.Errorf("ParseCommand(encryption) = %+v, %v, want a global encryption command", cmd, err)
	}
}
