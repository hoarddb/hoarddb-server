package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	hc "github.com/hoarddb/hoarddb-server/cluster"
)

// The handbook's ring chapter is the only source a Node.js or Python driver
// has, so its counts must be the committed vectors' counts. The coverage table
// of 10.9 is parsed, not trusted: a row added to v1.json without the page
// following it fails here.
const handbookWirePath = "../../../clients/handbook/wire.md"

// readHandbookPage reads one page of clients/handbook. Like committedVectors, it skips by name in
// the published tree, which carries no handbook. A development tree without the handbook, or a
// handbook without the page, fails.
func readHandbookPage(t *testing.T, path string) string {
	t.Helper()
	page, err := os.ReadFile(path)
	if err == nil {
		return string(page)
	}
	if _, dirErr := os.Stat(filepath.Dir(path)); errors.Is(dirErr, fs.ErrNotExist) {
		if _, markerErr := os.Stat(privateTreeMarker); errors.Is(markerErr, fs.ErrNotExist) {
			t.Skipf("published server tree: clients/handbook is not part of it, so there is no %s to check", path)
		}
	}
	t.Fatalf("reading the handbook %s: %v; a driver is built from this page", path, err)
	return ""
}

// ringVectorGroup is the v1.json group that holds every ring row.
const ringVectorGroup = "ring"

// ringOpcodeNames are the entry ring's opcodes: the seven a driver sends and the
// reply that answers them.
var ringOpcodeNames = map[string]bool{
	"RING_LIST":     true,
	"RING_COUNT":    true,
	"RING_KEYED":    true,
	"RING_ADMIN":    true,
	"RING_TOPOLOGY": true,
	"RING_BATCH":    true,
	"RING_GET_MANY": true,
	"RING_REPLY":    true,
}

// ringVectorCount is one row of the handbook's coverage table: the rows of one
// opcode, split into the exchanges that show bytes and the refusals that do not.
type ringVectorCount struct {
	rows, exchanges, refusals int
}

// ringVectorSide is the request or the response of one vector row.
type ringVectorSide struct {
	OpcodeName string `json:"opcode_name"`
	PayloadHex string `json:"payload_hex"`
}

// ringVectorRow is the part of one vector row this test reads.
type ringVectorRow struct {
	Name     string          `json:"name"`
	Group    string          `json:"group"`
	Kind     string          `json:"kind"`
	Request  *ringVectorSide `json:"request"`
	Response *ringVectorSide `json:"response"`
}

// ringVectorFile is the part of v1.json this test reads.
type ringVectorFile struct {
	Vectors []ringVectorRow `json:"vectors"`
}

func TestHandbookRingCoverageMatchesTheVectors(t *testing.T) {
	committed := committedVectors(t)
	page := readHandbookPage(t, handbookWirePath)
	chapter := handbookBlock(t, page, "## 10. Ring opcodes", "\n## ")
	vectors := readRingVectorFile(t, committed)
	checkRingChapterTitle(t, chapter)
	checkRingClassTable(t, chapter, vectors)
	checkRingCoverageTable(t, chapter, vectors)
}

// checkRingChapterTitle holds section 10 to the opcode range it covers:
// RING_GET_MANY is 0xE1, one past the 0xE0 the title used to stop at.
func checkRingChapterTitle(t *testing.T, chapter string) {
	t.Helper()
	title, _, _ := strings.Cut(chapter, "\n")
	rangeOf := regexp.MustCompile(`^## 10\. Ring opcodes \(0x([0-9A-F]{2}) to 0x([0-9A-F]{2})\)$`)
	match := rangeOf.FindStringSubmatch(strings.TrimSpace(title))
	switch {
	case match == nil:
		t.Errorf("section 10 is titled %q; it must name the opcode range it covers, 0xDA to 0xE1", title)
	case match[1] != "DA" || match[2] != "E1":
		t.Errorf("section 10 says its opcodes run from 0x%s to 0x%s; the ring's run from 0xDA to 0xE1", match[1], match[2])
	}
}

// checkRingClassTable holds the table and the vectors to each other, in both
// directions: a class a committed exchange writes but the table does not name is
// a codec written from guesswork, and a class the table names but no exchange
// proves is a form a driver implements from prose alone.
func checkRingClassTable(t *testing.T, chapter string, vectors ringVectorFile) {
	t.Helper()
	keyed := handbookBlock(t, chapter, "### 10.3", "\n### ")
	documented := map[byte]bool{}
	for _, cells := range markdownTableRows(keyed) {
		if len(cells) == 0 || len(cells[0]) != 2 {
			continue
		}
		class, err := strconv.ParseUint(cells[0], 16, 8)
		if err != nil {
			continue
		}
		documented[byte(class)] = true
	}
	exchangeClasses := keyedExchangeClasses(t, vectors)
	for _, class := range exchangeClasses {
		if !documented[class] {
			t.Errorf("the class table of 10.3 has no row for 0x%02X, which a committed RING_KEYED exchange carries", class)
		}
	}
	for class := range documented {
		if !slices.Contains(exchangeClasses, class) {
			t.Errorf("the class table of 10.3 names 0x%02X and no committed RING_KEYED exchange carries it; the page tells a driver every class has a vector row", class)
		}
	}
}

// checkRingCoverageTable compares every row of the 10.9 coverage table with the
// counts taken from the vectors, and the total with the group's size.
func checkRingCoverageTable(t *testing.T, chapter string, vectors ringVectorFile) {
	t.Helper()
	section := handbookBlock(t, chapter, "### 10.9", "\n### ")
	const marker = "**Vector coverage.**"
	start := strings.Index(section, marker)
	if start < 0 {
		t.Fatalf("10.9 has no %s paragraph; the counts a driver reads must come from the file", marker)
	}
	computed, computedTotal := ringVectorCountsOf(t, vectors)

	prose := section[start:]
	if end := strings.Index(prose, "\n|"); end >= 0 {
		prose = prose[:end]
	}
	claimed := regexp.MustCompile(`holds ([0-9]+) rows`).FindStringSubmatch(prose)
	if claimed == nil {
		t.Fatalf("the %s paragraph does not say how many rows the %s group holds; write it as \"holds <n> rows\"", marker, ringVectorGroup)
	}
	if claimed[1] != strconv.Itoa(computedTotal.rows) {
		t.Errorf("the page says the %s group holds %s rows; v1.json holds %d", ringVectorGroup, claimed[1], computedTotal.rows)
	}

	documented := map[string]ringVectorCount{}
	var documentedTotal ringVectorCount
	haveTotal := false
	for _, cells := range markdownTableRows(section[start:]) {
		opcode := backtickedName(cells[0])
		isTotal := strings.Trim(cells[0], "*") == "Total"
		if opcode == "" && !isTotal {
			continue // the header and the separator name no opcode
		}
		if len(cells) != 4 {
			t.Fatalf("a row of the 10.9 coverage table has %d cells, want 4: %q", len(cells), strings.Join(cells, " | "))
		}
		count := parseRingVectorCount(t, cells[1:])
		if isTotal {
			documentedTotal, haveTotal = count, true
			continue
		}
		documented[opcode] = count
	}

	for opcode, want := range computed {
		got, ok := documented[opcode]
		if !ok {
			t.Errorf("the coverage table of 10.9 has no row for %s, and the ring group holds %d rows that carry it", opcode, want.rows)
			continue
		}
		if got != want {
			t.Errorf("the coverage table says %s has %d rows, %d exchanges and %d refusals; the vectors hold %d, %d and %d",
				opcode, got.rows, got.exchanges, got.refusals, want.rows, want.exchanges, want.refusals)
		}
	}
	for opcode := range documented {
		if _, ok := computed[opcode]; !ok {
			t.Errorf("the coverage table has a row for %s and no %s row carries it", opcode, ringVectorGroup)
		}
	}
	if !haveTotal {
		t.Errorf("the coverage table has no **Total** row; the %s group holds %d rows and a reader cannot check the sum", ringVectorGroup, computedTotal.rows)
	} else if documentedTotal != computedTotal {
		t.Errorf("the coverage table's total is %d rows, %d exchanges and %d refusals; the %s group holds %d, %d and %d",
			documentedTotal.rows, documentedTotal.exchanges, documentedTotal.refusals,
			ringVectorGroup, computedTotal.rows, computedTotal.exchanges, computedTotal.refusals)
	}
}

// ringVectorCountsOf counts the ring group by opcode. A row is counted under its
// request's opcode; a row with no request, such as a refused reply, is counted
// under its response's opcode, which is how the handbook's table is written.
func ringVectorCountsOf(t *testing.T, vectors ringVectorFile) (map[string]ringVectorCount, ringVectorCount) {
	t.Helper()
	counts := map[string]ringVectorCount{}
	var total ringVectorCount
	for _, row := range vectors.Vectors {
		if row.Group != ringVectorGroup {
			for _, side := range []*ringVectorSide{row.Request, row.Response} {
				if side != nil && ringOpcodeNames[side.OpcodeName] {
					t.Errorf("%q is in the %q group and carries the ring opcode %s; the ring coverage is counted over the %s group alone",
						row.Name, row.Group, side.OpcodeName, ringVectorGroup)
				}
			}
			continue
		}
		opcode := ""
		if row.Request != nil {
			opcode = row.Request.OpcodeName
		}
		if opcode == "" && row.Response != nil {
			opcode = row.Response.OpcodeName
		}
		if opcode == "" {
			t.Errorf("the ring row %q has neither a request nor a response opcode, so it cannot be counted", row.Name)
			continue
		}
		count := counts[opcode]
		count.rows++
		total.rows++
		switch row.Kind {
		case "exchange":
			count.exchanges++
			total.exchanges++
		case "refuse":
			count.refusals++
			total.refusals++
		default:
			t.Errorf("the ring row %q is of kind %q, which is neither an exchange nor a refuse", row.Name, row.Kind)
		}
		counts[opcode] = count
	}
	return counts, total
}

// keyedExchangeClasses returns the class bytes of the committed RING_KEYED
// exchanges, in order and once each. A refusal row may carry a byte that is not
// a class (the unknown-class row carries 0x7F), so only exchanges count.
func keyedExchangeClasses(t *testing.T, vectors ringVectorFile) []byte {
	t.Helper()
	var classes []byte
	for _, row := range vectors.Vectors {
		if row.Group != ringVectorGroup || row.Kind != "exchange" || row.Request == nil || row.Request.OpcodeName != "RING_KEYED" {
			continue
		}
		payload, err := hex.DecodeString(row.Request.PayloadHex)
		if err != nil {
			t.Fatalf("the request of %q is not hex: %v", row.Name, err)
		}
		// The 20-byte prologue comes first; a row shorter than that has no class
		// byte and cannot be an exchange.
		if len(payload) <= ringPrologueLengthForHandbook {
			continue
		}
		class := payload[ringPrologueLengthForHandbook]
		if !slices.Contains(classes, class) {
			classes = append(classes, class)
		}
	}
	if len(classes) == 0 {
		t.Fatalf("no committed RING_KEYED exchange carries a class byte; the vectors and this test disagree about the row format")
	}
	return classes
}

// ringPrologueLengthForHandbook is the 20-byte client prologue of the handbook's client-prologue part,
// the offset of the class byte in a RING_KEYED payload.
const ringPrologueLengthForHandbook = 20

// readRingVectorFile decodes the rows of the committed vector file.
func readRingVectorFile(t *testing.T, committed []byte) ringVectorFile {
	t.Helper()
	var file ringVectorFile
	if err := json.Unmarshal(committed, &file); err != nil {
		t.Fatalf("decoding the committed vectors: %v", err)
	}
	return file
}

// handbookBlock returns one section of the page: from its heading to the next
// heading at the same level, or to the end of the page.
func handbookBlock(t *testing.T, page, heading, next string) string {
	t.Helper()
	start := strings.Index(page, heading)
	if start < 0 {
		t.Fatalf("the handbook has no section beginning %q", heading)
	}
	block := page[start:]
	if end := strings.Index(block[len(heading):], next); end >= 0 {
		block = block[:len(heading)+end]
	}
	return block
}

// markdownTableRows returns the cells of every table row in text, the header and
// the separator rows included. The caller decides which rows it reads.
func markdownTableRows(text string) [][]string {
	var rows [][]string
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "|") {
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		rows = append(rows, cells)
	}
	return rows
}

// parseRingVectorCount reads the three count cells of a coverage row.
func parseRingVectorCount(t *testing.T, cells []string) ringVectorCount {
	t.Helper()
	var count ringVectorCount
	fields := []*int{&count.rows, &count.exchanges, &count.refusals}
	for i, field := range fields {
		number, err := strconv.Atoi(strings.Trim(cells[i], "*"))
		if err != nil || number < 0 {
			t.Fatalf("the coverage cell %q is not a count: %v", cells[i], err)
		}
		*field = number
	}
	return count
}

// backtickedName returns the first backticked token of a table cell, which is
// how the coverage table names its opcode.
func backtickedName(cell string) string {
	open := strings.IndexByte(cell, '`')
	if open < 0 {
		return ""
	}
	rest := cell[open+1:]
	close := strings.IndexByte(rest, '`')
	if close < 0 {
		return ""
	}
	return rest[:close]
}

// handbookOperationsPath is the handbook page that explains the operator's answers.
const handbookOperationsPath = "../../../clients/handbook/operations.md"

// TestHandbookNamesTheWaitingMembersOfDescribeNode: a driver learns describe_node's members from
// this page, so its row must name every waiting member the committed vectors carry.
func TestHandbookNamesTheWaitingMembersOfDescribeNode(t *testing.T) {
	page := readHandbookPage(t, handbookOperationsPath)
	var describe string
	for line := range strings.Lines(page) {
		if strings.HasPrefix(line, "| `describe_node` |") {
			describe = line
		}
	}
	if describe == "" {
		t.Fatalf("%s has no describe_node row", handbookOperationsPath)
	}
	const name = "ring admin: describe a member that waits for two down members"
	carried := 0
	for _, row := range ringGroupVectors(t) {
		if row.Name != name {
			continue
		}
		for _, field := range row.Response.Fields {
			if !strings.HasPrefix(field, "waiting") {
				continue
			}
			carried++
			member, element, nested := strings.Cut(field, "[].")
			if nested && !regexp.MustCompile("`"+member+"`[^)]*\\b"+element+"\\b").MatchString(describe) {
				t.Errorf("the describe_node row does not name %s inside %s", element, member)
			}
			if !strings.Contains(describe, "`"+member+"`") {
				t.Errorf("the describe_node row does not name `%s`", member)
			}
		}
	}
	if carried == 0 {
		t.Fatalf("vector %q carries no waiting member: the row has nothing to be held to", name)
	}
}

// handbookSection is the text of one "### " section of the handbook's operations page, from its
// heading to the next heading, with every run of white space as one space.
func handbookSection(t *testing.T, heading string) string {
	t.Helper()
	page := readHandbookPage(t, handbookOperationsPath)
	_, rest, found := strings.Cut(page, "\n### "+heading+"\n")
	if !found {
		t.Fatalf("%s has no section %q", handbookOperationsPath, heading)
	}
	section, _, _ := strings.Cut(rest, "\n##")
	return strings.Join(strings.Fields(section), " ")
}

// TestHandbookDoesNotPromiseALossAtOnce: a slot whose last holder is down waits for it, so a write
// only that holder has is refused and not gone. An operator told it is gone has no reason to start
// the holder in time, which is what makes the loss real.
func TestHandbookDoesNotPromiseALossAtOnce(t *testing.T) {
	const degradedHeading = "When an `applied_degraded` write can be lost"
	const appliedHeading = "When an `applied` write can be lost"
	degraded, applied := handbookSection(t, degradedHeading), handbookSection(t, appliedHeading)

	for _, former := range []string{
		"It is lost when its only holder goes down and the other members take over the data it held before another copy has caught up",
		"a write the first member held alone is gone",
		"no copy holds the write, so reading it back then says whether it survived",
	} {
		if strings.Contains(degraded, former) {
			t.Errorf("section %q still says %q: the slots now wait for that holder", degradedHeading, former)
		}
	}
	if former := "and no other copy has the write yet. The other members then take over the data without it"; strings.Contains(applied, former) {
		t.Errorf("section %q still says %q: a copy that was down or behind waits for the lost member", appliedHeading, former)
	}

	for _, named := range []struct{ text, why string }{
		{"`UNAVAILABLE`", "the code of the refusal while the slots wait"},
		{"10 minutes (`dead_ms`)", "how long the slots wait"},
		{"`replace_node`", "the command that gives up the holder's copy"},
		{"was up the whole time", "the case that has no wait: a copy that never went down but was slow"},
		{"cluster version " + strconv.FormatInt(int64(hc.FeatureHoldFacts.Level), 10), "the version the wait starts at"},
	} {
		if !strings.Contains(degraded, named.text) {
			t.Errorf("section %q does not name %s: %s", degradedHeading, named.text, named.why)
		}
	}
	if !strings.Contains(applied, "was up the whole time") {
		t.Errorf("section %q does not say which copy takes over without waiting", appliedHeading)
	}
}
