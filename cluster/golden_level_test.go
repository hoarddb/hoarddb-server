package cluster

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// goldenFeature is one Feature declared in cluster/features.go, with the name of the variable
// that holds it. The row test reads the source so a new feature row is seen without editing this
// test.
type goldenFeature struct {
	ident string
	name  string
	level uint8
}

// declaredFeatures reads every Feature{Name: ..., Level: ...} variable in cluster/features.go.
func declaredFeatures(t *testing.T) []goldenFeature {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "features.go", nil, 0)
	if err != nil {
		t.Fatalf("reading features.go: %v", err)
	}
	intLiteral := func(expr ast.Expr) (int, bool) {
		lit, ok := expr.(*ast.BasicLit)
		if !ok || lit.Kind != token.INT {
			return 0, false
		}
		n, err := strconv.Atoi(lit.Value)
		return n, err == nil
	}
	var features []goldenFeature
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			valueSpec := spec.(*ast.ValueSpec)
			for i, value := range valueSpec.Values {
				lit, ok := value.(*ast.CompositeLit)
				if !ok {
					continue
				}
				ident, ok := lit.Type.(*ast.Ident)
				if !ok || ident.Name != "Feature" {
					continue
				}
				var name string
				var haveName bool
				var level int
				var haveLevel bool
				for _, elt := range lit.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					key, ok := kv.Key.(*ast.Ident)
					if !ok {
						continue
					}
					switch key.Name {
					case "Name":
						if basic, ok := kv.Value.(*ast.BasicLit); ok && basic.Kind == token.STRING {
							if unquoted, err := strconv.Unquote(basic.Value); err == nil {
								name, haveName = unquoted, true
							}
						}
					case "Level":
						if n, ok := intLiteral(kv.Value); ok && n >= 0 && n <= 255 {
							level, haveLevel = n, true
						}
					}
				}
				if !haveName || !haveLevel || i >= len(valueSpec.Names) {
					t.Fatalf("features.go has a Feature at line %d this test cannot read: give it a string Name and an integer Level", fset.Position(lit.Pos()).Line)
				}
				features = append(features, goldenFeature{ident: valueSpec.Names[i].Name, name: name, level: uint8(level)})
			}
		}
	}
	if len(features) == 0 {
		t.Fatal("features.go declares no Feature this test can read: the row test would pass every golden change")
	}
	return features
}

// featureGoldenLinks states which Feature row covers a golden line that no vocabularyLevels row
// names, by the Feature's Go identifier in cluster/features.go. A link is the line's exact full
// text, never a prefix or a word match: a new golden line, even one under an already linked
// "domain durability" or "wire forwardReadVouched" prefix, needs its own entry naming a Feature row
// at its level, so a value the Feature does not cover cannot ride on an older link.
var featureGoldenLinks = map[string]string{
	`domain durability word "durable" -> 0`:  "FeatureBufferedDurability",
	`domain durability word "buffered" -> 1`: "FeatureBufferedDurability",
	`domain durability: durability is "\x00probe" and a durability is durable or buffered. Leave durability out for durable.`: "FeatureBufferedDurability",
	"wire seedRecordFlagRetiredIntact 0x01": "FeatureRetiredIntactRecord",
	"wire forwardReadVouched 4":             "FeatureVouchedDeclarationRead",
	"wire holdFactsRecordVersion 0x01":      "FeatureHoldFacts",
	"wire holdWaitFlagExhausted 0x01":       "FeatureHoldFacts",
	"wire holdWaitNumbersBytes 0x18":        "FeatureHoldFacts",
	"storage NSHoldFacts 0x10":              "FeatureHoldFacts",
	"wire forwardReadSnapshot 0x80":         "FeatureDumpSnapshot",
	"storage WALSegmentHeaderLen 32":        "FeatureCheckedLogHeader",
	"storage walV3ChecksumOffset 28":        "FeatureCheckedLogHeader",
	"storage walV3FlagFormat3 0x04":         "FeatureCheckedLogHeader",
	"storage walV3NumberOffset 24":          "FeatureCheckedLogHeader",
}

// linkedFeatureCoversLine reports whether line has a stated exact link to a Feature row at level.
// There is no `domain ` branch in goldenLineHasRow: a vocabularyLevels Path row names a field
// path, not a word, so it cannot say which "domain <path> word" values it covers, and letting it
// cover any domain line would admit an unrowed value such as "sync".
func linkedFeatureCoversLine(line string, level uint8, features []goldenFeature) bool {
	ident, linked := featureGoldenLinks[line]
	if !linked {
		return false
	}
	for _, feature := range features {
		if feature.ident == ident && feature.level == level {
			return true
		}
	}
	return false
}

// goldenLineHasRow reports whether one line of state-vocabulary.txt or ondisk-vocabulary.txt is
// covered by a vocabularyLevels row or Feature row at level. Header lines (the level, the format
// numbers that move with the level and the golden's own record versions) are not vocabulary items.
func goldenLineHasRow(line string, level uint8, table vocabulary, features []goldenFeature) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return true
	}
	if strings.HasPrefix(trimmed, "level ") ||
		strings.HasPrefix(trimmed, "command_version ") ||
		strings.HasPrefix(trimmed, "snapshot_version ") ||
		strings.HasPrefix(trimmed, "ring_format ") {
		return true
	}
	fields := strings.Fields(trimmed)
	if len(fields) >= 2 && fields[0] == "kind" && strings.HasPrefix(fields[1], "0x") {
		kindValue, err := strconv.ParseUint(strings.TrimPrefix(fields[1], "0x"), 16, 8)
		if err != nil {
			return false
		}
		kind := byte(kindValue)
		if len(fields) == 2 {
			for item, feature := range table {
				if feature.Level == level && item.Kind == kind {
					return true
				}
			}
			return linkedFeatureCoversLine(trimmed, level, features)
		}
		if len(fields) >= 4 && fields[2] == "field" {
			path := fields[3]
			for item, feature := range table {
				if feature.Level == level && item.Kind == kind && item.Path == path {
					return true
				}
			}
			return linkedFeatureCoversLine(trimmed, level, features)
		}
	}
	if strings.HasPrefix(trimmed, "snapshot.") && len(fields) >= 2 {
		path := fields[0]
		for item, feature := range table {
			if feature.Level == level && item.Path == path {
				return true
			}
		}
		return linkedFeatureCoversLine(trimmed, level, features)
	}
	return linkedFeatureCoversLine(trimmed, level, features)
}

// addedGoldenLines returns the lines present in current and absent from previous, in current order.
func addedGoldenLines(previous, current []string) []string {
	seen := map[string]bool{}
	for _, line := range previous {
		seen[line] = true
	}
	var added []string
	for _, line := range current {
		if !seen[line] {
			added = append(added, line)
		}
	}
	return added
}

func goldenLines(text string) []string {
	trimmed := strings.TrimSuffix(text, "\n")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n")
}

func uncoveredGoldenLines(lines []string, level uint8, table vocabulary, features []goldenFeature) []string {
	var uncovered []string
	for _, line := range lines {
		if !goldenLineHasRow(line, level, table, features) {
			uncovered = append(uncovered, line)
		}
	}
	return uncovered
}

// TestEveryItemAddedAtALevelHasARow: every line the two replicated-vocabulary goldens gained at
// StateLevel has a vocabularyLevels or Feature row at StateLevel. The previous level's copies are
// kept as ...-<L-1>.txt. The fixture at the end proves an unrowed line fails the check, so the
// test cannot pass by reading no added lines. Against: a golden line added at a level bump without
// its row, and a row at the previous level.
func TestEveryItemAddedAtALevelHasARow(t *testing.T) {
	level := StateLevel
	if level == 0 {
		t.Fatal("StateLevel is 0")
	}
	previousLevel := level - 1
	stateGolden := "testdata/state-vocabulary.txt"
	statePrevious := fmt.Sprintf("testdata/state-vocabulary-%d.txt", previousLevel)
	onDiskGolden := "wire/testdata/ondisk-vocabulary.txt"
	onDiskPrevious := fmt.Sprintf("wire/testdata/ondisk-vocabulary-%d.txt", previousLevel)

	readGolden := func(path string) string {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v: the previous level's golden is kept as %s when the state level moves", path, err, path)
		}
		return string(raw)
	}

	stateCur := readGolden(stateGolden)
	statePrev := readGolden(statePrevious)
	onDiskCur := readGolden(onDiskGolden)
	onDiskPrev := readGolden(onDiskPrevious)

	for _, golden := range []string{stateCur, onDiskCur, statePrev, onDiskPrev} {
		if len(goldenLines(golden)) == 0 {
			t.Fatal("a vocabulary golden is empty: regenerate it with 'go test ./cluster -run TestStateLevel -update'")
		}
	}
	if got, want := goldenLines(stateCur)[0], fmt.Sprintf("level %d", level); got != want {
		t.Fatalf("%s starts %q, want %q", stateGolden, got, want)
	}
	if got, want := goldenLines(onDiskCur)[0], fmt.Sprintf("level %d", level); got != want {
		t.Fatalf("%s starts %q, want %q", onDiskGolden, got, want)
	}
	if got, want := goldenLines(statePrev)[0], fmt.Sprintf("level %d", previousLevel); got != want {
		t.Fatalf("%s starts %q, want %q", statePrevious, got, want)
	}
	if got, want := goldenLines(onDiskPrev)[0], fmt.Sprintf("level %d", previousLevel); got != want {
		t.Fatalf("%s starts %q, want %q", onDiskPrevious, got, want)
	}

	features := declaredFeatures(t)
	added := append(
		addedGoldenLines(goldenLines(statePrev), goldenLines(stateCur)),
		addedGoldenLines(goldenLines(onDiskPrev), goldenLines(onDiskCur))...,
	)
	if uncovered := uncoveredGoldenLines(added, level, vocabularyLevels, features); len(uncovered) > 0 {
		t.Fatalf("golden lines added at level %d have no vocabularyLevels row in cluster/vocabulary.go or Feature row in cluster/features.go (linked by exact line in featureGoldenLinks, cluster/golden_level_test.go) at level %d: %q. Add the row at level %d, add the exact line to featureGoldenLinks if a Feature covers it, then regenerate the goldens with 'go test ./cluster -run TestStateLevel -update' and 'go test ./cluster/wire -run TestStateLevelMovesWithTheOnDiskFormats -update'", level, level, uncovered, level)
	}

	// Failing proof: a line added in the fixture with no row at level must be reported, including
	// one whose words overlap a Feature's name and identifier (kind/catch with FeatureCatchUpKind).
	fixturePrevious := []string{fmt.Sprintf("level %d", level), "kind 0x05 field storage string"}
	fixtureCurrent := append(append([]string{}, fixturePrevious...),
		"kind 0x05 field zz_fixture_no_row string",
		"kind 0x0c field catch string",
		`domain durability word "zz_fixture" -> 9`,
		"domain durability: durability is sync and a durability is durable, buffered or sync.",
		"wire forwardReadVouched zz_fixture_new_value",
		"wire seedRecordFlagRetiredIntact zz_fixture_new_value",
	)
	fixtureUncovered := uncoveredGoldenLines(addedGoldenLines(fixturePrevious, fixtureCurrent), level, vocabularyLevels, features)
	want := []string{"kind 0x05 field zz_fixture_no_row string", "kind 0x0c field catch string", `domain durability word "zz_fixture" -> 9`,
		"domain durability: durability is sync and a durability is durable, buffered or sync.",
		"wire forwardReadVouched zz_fixture_new_value",
		"wire seedRecordFlagRetiredIntact zz_fixture_new_value"}
	if !slices.Equal(fixtureUncovered, want) {
		t.Fatalf("the fixture's unrowed lines were not all reported: got %q, want %q", fixtureUncovered, want)
	}
}
