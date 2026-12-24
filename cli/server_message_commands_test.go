package cli

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// quotedCommand matches a command a server message tells the operator to
// type: a single-quoted string after "run", "use", "try", "or" or a "/"
// separating two alternatives. Mentions in other positions ("pass 'in
// <database>'") are phrases, not commands, and are not matched.
var quotedCommand = regexp.MustCompile(`(?:[Rr]un|[Uu]se|[Tt]ry|or|/) '([a-z][^']*)'`)

// placeholder is a <name> slot or a format verb inside a quoted command.
var placeholder = regexp.MustCompile(`<[^>]+>|%[sqdv]`)

// shellCommand matches a command a server message quotes for the shell rather than for the
// prompt: the hoarddb binary, its verb and its arguments ('hoarddb dump --out FILE'). The prompt
// takes the same verb and arguments without the binary's name, so the sweep checks those.
var shellCommand = regexp.MustCompile(`^hoarddb\s+(.+)$`)

func concreteCommand(quoted string) string {
	return placeholder.ReplaceAllString(quoted, "app")
}

// promptForm is the quoted command as the prompt takes it: a shell command loses the binary's
// name, and a prompt statement is returned unchanged.
func promptForm(quoted string) string {
	if match := shellCommand.FindStringSubmatch(quoted); match != nil {
		return match[1]
	}
	return quoted
}

// TestServerMessagesNameParsableCommands sweeps the server's source for the
// same class: a message that tells the operator to run a command the CLI
// does not accept. A quoted bare verb ('migrate', 'remove-node') is a
// mention of the command, and passes when the CLI knows the verb — its parse
// error is then a usage line. An unknown command fails. A quoted command that
// names the hoarddb binary is a shell command, and is checked as the prompt
// statement it becomes once the binary's name is dropped.
func TestServerMessagesNameParsableCommands(t *testing.T) {
	sources, err := filepath.Glob(filepath.Join("..", "server", "*.go"))
	if err != nil {
		t.Fatalf("listing the server sources: %v", err)
	}
	checked := 0
	for _, path := range sources {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		source, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		for _, match := range quotedCommand.FindAllStringSubmatch(string(source), -1) {
			checked++
			_, err := ParseCommand(promptForm(concreteCommand(match[1])))
			if err == nil || strings.HasPrefix(err.Error(), "usage:") {
				continue
			}
			// A shell verb with no prompt statement (dump, restore) is checked
			// against the binary's own verb table instead.
			if shell := shellCommand.FindStringSubmatch(match[1]); shell != nil {
				if _, isVerb := verbRunners[strings.Fields(shell[1])[0]]; isVerb {
					continue
				}
			}
			t.Errorf("%s tells the operator to run %q, which the CLI rejects: %v", filepath.Base(path), match[1], err)
		}
	}
	if checked == 0 {
		t.Fatal("the sweep found no quoted command in the server's messages; the pattern no longer matches how they are written")
	}
}
