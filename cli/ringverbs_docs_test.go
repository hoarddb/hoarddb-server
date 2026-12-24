package cli

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestReadmeStoreTableNamesUnwiredVerbs is BUG-1212's acceptance test: the
// README's stores table presents all six store types, so a store that ringVerbs
// marks NotYet for some verb must say so in the table's "Runs from the shell"
// column. A store type the verb table gains cannot be missing from the README.
func TestReadmeStoreTableNamesUnwiredVerbs(t *testing.T) {
	notYet := map[string][]string{}
	for _, verb := range ringVerbs {
		for _, store := range verb.NotYet {
			notYet[store] = append(notYet[store], verb.Name)
		}
	}
	if len(notYet) == 0 {
		t.Fatal("ringVerbs has no NotYet pairings: the scan would prove nothing")
	}

	readme := string(repofile.Read(t, "README.md"))
	shellColumn, rows, err := readmeStoreTable(readme)
	if err != nil {
		t.Fatalf("README.md: %v", err)
	}
	if shellColumn < 0 {
		t.Fatalf("README.md stores table has no %q column to mark %s", "Runs from the shell", joinStoreNames(notYet))
	}
	for store, verbs := range notYet {
		sort.Strings(verbs)
		cells, ok := rows[store]
		if !ok {
			t.Errorf("README.md stores table has no row for %s, which has NotYet verbs %v", store, verbs)
			continue
		}
		if shellColumn >= len(cells) {
			t.Errorf("README.md row %s has no Runs from the shell cell", store)
			continue
		}
		if !readmeShellCellMarks(cells[shellColumn], verbs) {
			t.Errorf("README.md row %s says it runs from the shell %q, but ringVerbs marks %v NotYet; "+
				"the cell must say which verbs do not run (or that the store is count-only)",
				store, cells[shellColumn], verbs)
		}
	}
}

// readmeStoreTable parses the markdown table under "## The stores". It returns
// the index of the "Runs from the shell" column, or -1 when that column is
// absent, and each row keyed by the store word in its first cell.
func readmeStoreTable(readme string) (int, map[string][]string, error) {
	lines := strings.Split(readme, "\n")
	start := -1
	for i, line := range lines {
		if strings.TrimSpace(line) == "## The stores" {
			start = i + 1
			break
		}
	}
	if start < 0 {
		return -1, nil, fmt.Errorf("could not find the section '## The stores'")
	}
	var header []string
	rows := map[string][]string{}
	for _, line := range lines[start:] {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "## ") {
			break
		}
		if !strings.HasPrefix(trimmed, "|") {
			if header != nil && trimmed == "" {
				break
			}
			continue
		}
		cells := strings.Split(strings.Trim(trimmed, "|"), "|")
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		if header == nil {
			header = cells
			continue
		}
		if isTableRule(cells) {
			continue
		}
		if len(cells) > 0 {
			store := strings.Trim(cells[0], "`")
			rows[store] = cells
		}
	}
	if header == nil {
		return -1, nil, fmt.Errorf("the table under '## The stores' has no header row")
	}
	for i, cell := range header {
		if strings.EqualFold(cell, "Runs from the shell") {
			return i, rows, nil
		}
	}
	return -1, rows, nil
}

func isTableRule(cells []string) bool {
	for _, cell := range cells {
		if strings.Trim(cell, "-: ") != "" {
			return false
		}
	}
	return true
}

func readmeShellCellMarks(cell string, verbs []string) bool {
	lowered := strings.ToLower(cell)
	if strings.Contains(lowered, "only") {
		return true
	}
	if !strings.Contains(lowered, "no ") && !strings.Contains(lowered, "not ") {
		return false
	}
	for _, verb := range verbs {
		if !strings.Contains(lowered, verb) {
			return false
		}
	}
	return true
}

func joinStoreNames(notYet map[string][]string) string {
	names := make([]string, 0, len(notYet))
	for store := range notYet {
		names = append(names, store)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}
