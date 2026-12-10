package config

import (
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Kinds of surface a deprecation can name. A wire message and an on-disk format are not here: they
// are versioned by the protocol major and the state level, not warned about.
const (
	KindConfigKey    = "config key"
	KindEnvVar       = "environment variable"
	KindCLIStatement = "CLI statement"
	KindCLIFlag      = "CLI flag"
)

// minimumDeprecationDays is how long a deprecated surface keeps working after the release that
// deprecated it shipped: the window the compatibility page promises.
const minimumDeprecationDays = 90

// Deprecation is one surface that still works and is going away. A row stays in the table until the
// release that removes the surface ships, and is deleted in the commit that removes it.
type Deprecation struct {
	// Surface is the thing itself: a dotted config key such as "storage.old_setting", a variable name,
	// the leading words of a CLI statement ("show buckets"), or a flag as typed ("--old-flag"). A config
	// key stays a real field of Config until its removal ships: the file loader never accepts a key
	// Config does not define, so a row cannot keep a removed key alive.
	Surface string
	// Kind is one of the Kind constants.
	Kind string
	// Verb is the CLI verb ("dump", "restore", "ingest") a CLI flag belongs to; empty is a flag of the
	// session, matched under any verb.
	Verb string
	// Since is the release that deprecated it, "MAJOR.MINOR", and ShippedOn the date that release shipped
	// (YYYY-MM-DD).
	Since, ShippedOn string
	// RemovedIn is the release that removes it, and RemovedAfter the date the old way stops: the later of
	// that release and 90 days after ShippedOn. The warning prints this date, so the page and the line
	// cannot disagree.
	RemovedIn, RemovedAfter string
	// Replacement is the exact key, variable, statement or flag to use instead.
	Replacement string
}

// deprecations is the table. It is empty at the first release: nothing is deprecated yet.
var deprecations = []Deprecation{}

var deprecationKinds = []string{KindConfigKey, KindEnvVar, KindCLIStatement, KindCLIFlag}

// validateDeprecations returns the first row that breaks the rule, naming the row and the field.
func validateDeprecations(rows []Deprecation) error {
	for _, row := range rows {
		if err := validateDeprecation(row); err != nil {
			return fmt.Errorf("deprecation of %q: %w", row.Surface, err)
		}
	}
	return nil
}

func validateDeprecation(row Deprecation) error {
	for field, text := range map[string]string{"Surface": row.Surface, "Replacement": row.Replacement, "Since": row.Since, "RemovedIn": row.RemovedIn} {
		if strings.TrimSpace(text) == "" {
			return fmt.Errorf("%s is blank", field)
		}
	}
	if !slices.Contains(deprecationKinds, row.Kind) {
		return fmt.Errorf("field Kind is %q, want one of %s", row.Kind, strings.Join(deprecationKinds, ", "))
	}
	sinceMajor, sinceMinor, err := parseRelease(row.Since)
	if err != nil {
		return fmt.Errorf("field Since: %w", err)
	}
	removedMajor, removedMinor, err := parseRelease(row.RemovedIn)
	if err != nil {
		return fmt.Errorf("field RemovedIn: %w", err)
	}
	if removedMajor < sinceMajor || (removedMajor == sinceMajor && removedMinor <= sinceMinor) {
		return fmt.Errorf("RemovedIn %s is not at least one minor release after Since %s", row.RemovedIn, row.Since)
	}
	shipped, err := time.Parse(time.DateOnly, row.ShippedOn)
	if err != nil {
		return fmt.Errorf("ShippedOn %q is not a YYYY-MM-DD date", row.ShippedOn)
	}
	deadline, err := time.Parse(time.DateOnly, row.RemovedAfter)
	if err != nil {
		return fmt.Errorf("RemovedAfter %q is not a YYYY-MM-DD date", row.RemovedAfter)
	}
	if deadline.Before(shipped.AddDate(0, 0, minimumDeprecationDays)) {
		return fmt.Errorf("RemovedAfter %s is under %d days after ShippedOn %s", row.RemovedAfter, minimumDeprecationDays, row.ShippedOn)
	}
	return nil
}

// parseRelease reads "MAJOR.MINOR".
func parseRelease(release string) (major, minor int, err error) {
	if _, err := fmt.Sscanf(release, "%d.%d", &major, &minor); err != nil || fmt.Sprintf("%d.%d", major, minor) != release {
		return 0, 0, fmt.Errorf("%q is not a release written MAJOR.MINOR", release)
	}
	return major, minor, nil
}

// missingSurfaces returns the rows whose surface exists reports as gone.
func missingSurfaces(rows []Deprecation, exists func(Deprecation) bool) []Deprecation {
	var missing []Deprecation
	for _, row := range rows {
		if !exists(row) {
			missing = append(missing, row)
		}
	}
	return missing
}

// configSurfaceExists reports whether a config key or variable row still names something Config
// reads. The CLI kinds belong to package cli, which checks them against its own grammar and flags.
func configSurfaceExists(row Deprecation) bool {
	switch row.Kind {
	case KindConfigKey:
		return configKeyPaths()[row.Surface]
	case KindEnvVar:
		return configEnvNames()[row.Surface]
	default:
		return true
	}
}

// configKeyPaths returns every dotted yaml key of Config.
func configKeyPaths() map[string]bool {
	paths := map[string]bool{}
	var walk func(structType reflect.Type, prefix string)
	walk = func(structType reflect.Type, prefix string) {
		for index := 0; index < structType.NumField(); index++ {
			field := structType.Field(index)
			key, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
			if key == "" || key == "-" {
				continue
			}
			paths[prefix+key] = true
			if field.Type.Kind() == reflect.Struct {
				walk(field.Type, prefix+key+".")
			}
		}
	}
	walk(reflect.TypeOf(Config{}), "")
	return paths
}

// configEnvNames returns every HOARDDB_* variable named by an env tag of Config.
func configEnvNames() map[string]bool {
	names := map[string]bool{}
	var walk func(structType reflect.Type)
	walk = func(structType reflect.Type) {
		for index := 0; index < structType.NumField(); index++ {
			field := structType.Field(index)
			if name := field.Tag.Get("env"); name != "" && name != "-" {
				names[name] = true
			}
			if field.Type.Kind() == reflect.Struct {
				walk(field.Type)
			}
		}
	}
	walk(reflect.TypeOf(Config{}))
	return names
}

// Deprecations returns a copy of the table.
func Deprecations() []Deprecation { return slices.Clone(deprecations) }

// Warning is the one line printed where a deprecated surface is used: what it is, the date and release
// it stops, and the exact replacement.
func Warning(deprecation Deprecation) string {
	return fmt.Sprintf("Deprecated: the %s %q still works, but it stops in release %s, no earlier than %s. Use %s instead.",
		deprecation.Kind, deprecation.Surface, deprecation.RemovedIn, deprecation.RemovedAfter, deprecation.Replacement)
}

// DeprecatedStatementIn returns the row of rows whose statement words begin line's words, so a row
// "show buckets" matches "SHOW  buckets in app;".
func DeprecatedStatementIn(rows []Deprecation, line string) (Deprecation, bool) {
	lineWords := strings.Fields(strings.ToLower(strings.TrimSuffix(strings.TrimSpace(line), ";")))
	for _, row := range rows {
		if row.Kind != KindCLIStatement {
			continue
		}
		surfaceWords := strings.Fields(strings.ToLower(row.Surface))
		if len(surfaceWords) > 0 && len(lineWords) >= len(surfaceWords) && slices.Equal(lineWords[:len(surfaceWords)], surfaceWords) {
			return row, true
		}
	}
	return Deprecation{}, false
}

// DeprecationForCLIStatement is DeprecatedStatementIn on the package table.
func DeprecationForCLIStatement(line string) (Deprecation, bool) {
	return DeprecatedStatementIn(deprecations, line)
}

// DeprecatedFlagsIn returns the rows of rows whose flag appears in args, in table order. A flag matches
// as -name, --name, -name=value or --name=value, and never as the prefix of a longer flag. Scanning stops
// at "--", after which an argument is a value. The verb is args[0] when it is not a flag: a row with a Verb
// matches only under that verb, and a row without one under any.
func DeprecatedFlagsIn(rows []Deprecation, args []string) []Deprecation {
	verb := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		verb = args[0]
	}
	if end := slices.Index(args, "--"); end >= 0 {
		args = args[:end]
	}
	var found []Deprecation
	for _, row := range rows {
		if row.Kind != KindCLIFlag || (row.Verb != "" && row.Verb != verb) {
			continue
		}
		name := strings.TrimLeft(row.Surface, "-")
		for _, arg := range args {
			if !strings.HasPrefix(arg, "-") {
				continue
			}
			given, _, _ := strings.Cut(strings.TrimLeft(arg, "-"), "=")
			if given == name {
				found = append(found, row)
				break
			}
		}
	}
	return found
}

// DeprecatedCLIFlagsIn is DeprecatedFlagsIn on the package table.
func DeprecatedCLIFlagsIn(args []string) []Deprecation {
	return DeprecatedFlagsIn(deprecations, args)
}

// DeprecatedSettingsInUse returns the rows of config keys the file at yamlPath sets (skipped when empty)
// and of variables getenv reports non-empty, in table order. The server logs each at start.
func DeprecatedSettingsInUse(yamlPath string, getenv func(string) string) ([]Deprecation, error) {
	setKeys := map[string]bool{}
	if yamlPath != "" {
		content, err := os.ReadFile(yamlPath)
		if err != nil {
			return nil, fmt.Errorf("reading %q for deprecated settings: %w", yamlPath, err)
		}
		var fileKeys map[string]any
		if err := yaml.Unmarshal(content, &fileKeys); err != nil {
			return nil, fmt.Errorf("reading %q for deprecated settings: %w", yamlPath, err)
		}
		flattenKeys(fileKeys, "", setKeys)
	}
	var inUse []Deprecation
	for _, row := range deprecations {
		if (row.Kind == KindConfigKey && setKeys[row.Surface]) || (row.Kind == KindEnvVar && getenv(row.Surface) != "") {
			inUse = append(inUse, row)
		}
	}
	return inUse, nil
}

// flattenKeys records every dotted key path of a decoded YAML mapping.
func flattenKeys(section map[string]any, prefix string, into map[string]bool) {
	for key, entry := range section {
		into[prefix+key] = true
		if nested, isSection := entry.(map[string]any); isSection {
			flattenKeys(nested, prefix+key+".", into)
		}
	}
}
