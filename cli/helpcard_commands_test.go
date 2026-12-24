package cli

import (
	"encoding/json"
	"flag"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
)

// The card's second half: the flags of the standalone verbs and the server's
// configuration keys. Like the statement half, it is walked from the tables the
// program itself reads (the verbs' own flag sets, config.Keys), so these tests
// check the walk's wiring and the facts a reader relies on, not a retyped copy.

// helpCardExtras is the part of the document these tests read. It is declared here
// for the reason helpCardDoc is: a test that read the implementation's struct could
// not see a field renamed under it.
type helpCardExtras struct {
	Commands []struct {
		ID       string   `json:"id"`
		Verb     string   `json:"verb"`
		Examples []string `json:"examples"`
		Flags    []struct {
			Name    string `json:"name"`
			Kind    string `json:"kind"`
			Usage   string `json:"usage"`
			Default string `json:"default"`
		} `json:"flags"`
	} `json:"commands"`
	ConfigKeys []struct {
		YAML    string `json:"yaml"`
		Env     string `json:"env"`
		Type    string `json:"type"`
		Default string `json:"default"`
		Retired bool   `json:"retired"`
		Refused string `json:"refused"`
	} `json:"config_keys"`
}

func decodeHelpCardExtras(t *testing.T) (helpCardExtras, string) {
	t.Helper()
	_, stdout, _ := runHelpJSON(t)
	var extras helpCardExtras
	if err := json.Unmarshal([]byte(stdout), &extras); err != nil {
		t.Fatalf("help --json did not print one JSON document: %v", err)
	}
	return extras, stdout
}

// wantVerbFlags is every flag a verb's own flag set declares, by name, read the way
// the verb reads them.
func wantVerbFlags(verb string) map[string]*flag.Flag {
	fs := flag.NewFlagSet(verb, flag.ContinueOnError)
	switch verb {
	case "dump":
		registerRingDumpFlags(fs, time.Time{})
	case "restore":
		registerRingRestoreFlags(fs)
	case "ingest":
		registerRingIngestFlags(fs)
	case "seed":
		registerSeedFlags(fs)
	case "plan":
		fs = planFlagSet(&planOptions{}, new(string))
	case "plan-trace-from-profile":
		planTraceFromProfileFlags(fs, &planTraceOptions{})
	case "hoarddb":
		registerGlobalFlags(fs)
	}
	flags := map[string]*flag.Flag{}
	fs.VisitAll(func(f *flag.Flag) { flags[f.Name] = f })
	// The card leaves the retired flag out; a user is not meant to pass it.
	delete(flags, retiredTokenFlagName)
	return flags
}

// TestHelpJSONListsTheFlagsOfEveryFlaggedVerb: the card names the five standalone
// verbs (and plan's own subcommand), each with exactly the flags its flag set
// declares, and the usage text is the flag's own.
func TestHelpJSONListsTheFlagsOfEveryFlaggedVerb(t *testing.T) {
	extras, _ := decodeHelpCardExtras(t)
	var ids []string
	for _, command := range extras.Commands {
		ids = append(ids, command.ID)
	}
	want := []string{"cli.dump", "cli.hoarddb", "cli.ingest", "cli.plan", "cli.plan-trace-from-profile", "cli.restore", "cli.seed"}
	if strings.Join(ids, ",") != strings.Join(want, ",") {
		t.Fatalf("the card's commands are %v, want %v (sorted by id)", ids, want)
	}
	for _, command := range extras.Commands {
		flags := wantVerbFlags(strings.TrimPrefix(command.ID, "cli."))
		if len(flags) == 0 {
			t.Fatalf("%s: the test found no flag set to compare with", command.ID)
		}
		listed := map[string]bool{}
		for _, got := range command.Flags {
			listed[got.Name] = true
			declared, ok := flags[got.Name]
			if !ok {
				t.Errorf("%s: the card lists --%s, which the verb does not declare", command.ID, got.Name)
				continue
			}
			if got.Usage != declared.Usage {
				t.Errorf("%s --%s: usage %q, want the flag's own %q", command.ID, got.Name, got.Usage, declared.Usage)
			}
		}
		for name := range flags {
			if !listed[name] {
				t.Errorf("%s: the verb declares --%s and the card does not list it", command.ID, name)
			}
		}
	}
	for _, fact := range []struct{ id, flag string }{
		{"cli.dump", "parallel"}, {"cli.dump", "bucket"}, {"cli.restore", "verify"},
		{"cli.ingest", "into"}, {"cli.ingest", "dry-run"}, {"cli.plan", "from"},
		{"cli.plan", "trace"}, {"cli.seed", "database"},
	} {
		found := false
		for _, command := range extras.Commands {
			for _, got := range command.Flags {
				found = found || (command.ID == fact.id && got.Name == fact.flag)
			}
		}
		if !found {
			t.Errorf("%s has no --%s in the card", fact.id, fact.flag)
		}
	}
}

// TestHelpJSONNamesEveryVerbOrSaysWhyNot: a verb added to verbRunners reaches the
// card or is named here with the reason it has no flags to list.
func TestHelpJSONNamesEveryVerbOrSaysWhyNot(t *testing.T) {
	extras, _ := decodeHelpCardExtras(t)
	inCard := map[string]bool{}
	for _, command := range extras.Commands {
		inCard[command.Verb] = true
	}
	notInCard := map[string]string{
		"help":        "its one flag, --json, is the card itself",
		"fingerprint": "it declares no flag",
	}
	var verbs []string
	for verb := range verbRunners {
		verbs = append(verbs, verb)
	}
	sort.Strings(verbs)
	for _, verb := range verbs {
		if _, excused := notInCard[verb]; !inCard[verb] && !excused {
			t.Errorf("verb %q is in verbRunners and neither in the card nor excused here", verb)
		}
	}
	for verb := range notInCard {
		if _, ok := verbRunners[verb]; !ok {
			t.Errorf("%q is excused here and is no verb", verb)
		}
		if inCard[verb] {
			t.Errorf("%q is excused as having no flags and the card lists it", verb)
		}
	}
}

// TestHelpJSONFlagKindsAndDefaults: kinds are one of four words, a repeatable flag
// is a list, and a default that depends on the clock is stated as a pattern so two
// builds print the same bytes.
func TestHelpJSONFlagKindsAndDefaults(t *testing.T) {
	extras, _ := decodeHelpCardExtras(t)
	foundHoarddb := false
	for _, command := range extras.Commands {
		if command.ID == "cli.hoarddb" {
			foundHoarddb = true
		}
	}
	if !foundHoarddb {
		t.Fatal("commands has no cli.hoarddb entry, so its flag kinds are not checked")
	}
	lists := map[string]bool{"cli.dump/member": true, "cli.dump/db": true, "cli.dump/fingerprint": true,
		"cli.restore/member": true, "cli.restore/fingerprint": true, "cli.ingest/fingerprint": true,
		"cli.seed/fingerprint": true, "cli.plan/fingerprint": true, "cli.plan/log": true,
		"cli.hoarddb/c": true, "cli.hoarddb/eval": true, "cli.hoarddb/f": true,
		"cli.hoarddb/file": true, "cli.hoarddb/fingerprint": true}
	kinds := map[string]bool{"boolean": true, "integer": true, "string": true, "list": true}
	for _, command := range extras.Commands {
		for _, got := range command.Flags {
			key := command.ID + "/" + got.Name
			if !kinds[got.Kind] {
				t.Errorf("%s: kind %q is not boolean, integer, string or list", key, got.Kind)
			}
			if lists[key] != (got.Kind == "list") {
				t.Errorf("%s: kind %q, but repeatable is %v", key, got.Kind, lists[key])
			}
			if key == "cli.dump/parallel" && (got.Kind != "integer" || got.Default != strconv.Itoa(ringDumpDefaultParallel)) {
				t.Errorf("%s: kind %q default %q, want integer and the verb's own default %d", key, got.Kind, got.Default, ringDumpDefaultParallel)
			}
			if key == "cli.dump/json" && got.Kind != "boolean" {
				t.Errorf("%s: kind %q, want boolean", key, got.Kind)
			}
			if key == "cli.dump/out" && got.Default != "hoarddb-<UTC time>.hoarddump" {
				t.Errorf("%s: default %q, want the pattern hoarddb-<UTC time>.hoarddump, never one run's clock", key, got.Default)
			}
		}
	}
}

// vendorName is the product words the website's own check flags, plus pg_dump, so a card
// that passes here cannot fail the site.
var vendorName = regexp.MustCompile(`(?i)\b(mongo\w*|mysql\w*|postgres\w*|redis|valkey|gridfs|bsondump|mariadb|cassandra|dynamodb|pg_dump)\b`)

// TestHelpJSONNamesNoOtherProduct: the card is machine data that lands on the site,
// where no other product is named, not even in a denial. A flag's usage is the
// thing to reword when this fails.
func TestHelpJSONNamesNoOtherProduct(t *testing.T) {
	_, text := decodeHelpCardExtras(t)
	for _, hit := range vendorName.FindAllString(text, -1) {
		t.Errorf("help --json names another product (%q); reword the flag usage or the statement text that carries it", hit)
	}
}

// TestHelpJSONListsEveryConfigKey: the card lists config.Keys in order apart from
// the settings nothing reads, and marks a retired or refused setting.
func TestHelpJSONListsEveryConfigKey(t *testing.T) {
	extras, _ := decodeHelpCardExtras(t)
	var want []config.Key
	for _, key := range config.Keys() {
		switch key.Env {
		case "HOARDDB_AUTO_REBALANCE", "HOARDDB_WRITE_CONCERN":
			continue
		}
		want = append(want, key)
	}
	if len(extras.ConfigKeys) != len(want) {
		t.Fatalf("the card lists %d config keys, want config.Keys' %d usable settings", len(extras.ConfigKeys), len(want))
	}
	for i, key := range want {
		got := extras.ConfigKeys[i]
		if got.YAML != key.YAML || got.Env != key.Env || got.Type != key.Type || got.Default != key.Default {
			t.Errorf("config key %d is %+v, want %+v", i, got, key)
		}
		wantRetired := key.Env == "HOARDDB_CLUSTER_ENABLED"
		wantRefused := ""
		if key.Env == "HOARDDB_REPLICATION_FACTOR" {
			wantRefused = "above 1 at start"
		}
		if got.Retired != wantRetired || got.Refused != wantRefused {
			t.Errorf("%s: retired %v refused %q, want retired %v refused %q", key.Env, got.Retired, got.Refused, wantRetired, wantRefused)
		}
	}
}

// TestVendorNameCoversTheSiteGate: the card test must flag every product word
// the website's own check flags, plus the dump tools of the SQL products, so
// a card that passes here cannot fail the site.
func TestVendorNameCoversTheSiteGate(t *testing.T) {
	for _, word := range []string{
		"MongoDB", "Mongo", "mongodump", "mongorestore", "mongosh", "bsondump", "GridFS",
		"Redis", "Valkey", "PostgreSQL", "Postgres", "MySQL", "MariaDB", "Cassandra", "DynamoDB",
		"pg_dump", "mysqldump",
	} {
		if !vendorName.MatchString("restore a " + word + " file") {
			t.Errorf("vendorName does not match %q", word)
		}
	}
}

// TestHelpJSONCommandExamplesParseThroughTheVerbsOwnFlags: every command carries at
// least one example, it starts with the verb as typed, and every flag in it is
// accepted by the verb's own flag set. Positionals (a file, a subcommand word) are
// stepped over the way the verbs' parsers do, so a mistyped or retired flag in an
// example fails here instead of on a reader's terminal.
func TestHelpJSONCommandExamplesParseThroughTheVerbsOwnFlags(t *testing.T) {
	extras, _ := decodeHelpCardExtras(t)
	foundHoarddb := false
	for _, command := range extras.Commands {
		if command.ID == "cli.hoarddb" {
			foundHoarddb = true
		}
	}
	if !foundHoarddb {
		t.Fatal("commands has no cli.hoarddb entry, so its examples are not checked")
	}
	flagSets := map[string]func() *flag.FlagSet{}
	for _, entry := range helpVerbFlagSets {
		flagSets[entry.verb] = entry.flags
	}
	for _, command := range extras.Commands {
		if len(command.Examples) == 0 {
			t.Errorf("%s has no example", command.ID)
		}
		for _, example := range command.Examples {
			prefix := "hoarddb " + command.Verb + " "
			if command.ID == "cli.hoarddb" {
				prefix = "hoarddb "
			}
			if !strings.HasPrefix(example, prefix) && example != strings.TrimSpace(prefix) {
				t.Errorf("%s example %q does not start with %q", command.ID, example, prefix)
				continue
			}
			flagSet := flagSets[command.Verb]()
			flagSet.SetOutput(io.Discard)
			remaining := strings.Fields(strings.TrimPrefix(example, strings.TrimSpace(prefix)))
			for len(remaining) > 0 {
				if err := flagSet.Parse(remaining); err != nil {
					t.Errorf("%s example %q: the verb's flag set refuses it: %v", command.ID, example, err)
					break
				}
				remaining = flagSet.Args()
				if len(remaining) > 0 {
					remaining = remaining[1:]
				}
			}
		}
	}
}
