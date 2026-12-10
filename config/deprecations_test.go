package config

import (
	"reflect"
	"strings"
	"testing"
)

// withDeprecations swaps the table for one test.
func withDeprecations(t *testing.T, rows []Deprecation) {
	t.Helper()
	saved := deprecations
	deprecations = rows
	t.Cleanup(func() { deprecations = saved })
}

func validRow() Deprecation {
	return Deprecation{
		Surface:      "storage.old_setting",
		Kind:         KindConfigKey,
		Since:        "1.4",
		ShippedOn:    "2027-01-10",
		RemovedIn:    "1.5",
		RemovedAfter: "2027-04-10",
		Replacement:  "storage.new_setting",
	}
}

// TestEveryDeprecationNamesItsRemovalReleaseAndReplacement guards the real table, which is empty at launch,
// and the rule on a fixture: a blank field, a removal that is not at least one minor release after the
// deprecation, or a deadline under 90 days after it fails.
func TestEveryDeprecationNamesItsRemovalReleaseAndReplacement(t *testing.T) {
	if err := validateDeprecations(deprecations); err != nil {
		t.Fatalf("the deprecation table is invalid: %v", err)
	}
	cases := []struct {
		name    string
		change  func(*Deprecation)
		wantErr string
	}{
		{"valid row", func(*Deprecation) {}, ""},
		{"blank surface", func(d *Deprecation) { d.Surface = "" }, "Surface"},
		{"blank kind", func(d *Deprecation) { d.Kind = "" }, "Kind"},
		{"unknown kind", func(d *Deprecation) { d.Kind = "gadget" }, "Kind"},
		{"blank replacement", func(d *Deprecation) { d.Replacement = "" }, "Replacement"},
		{"blank since", func(d *Deprecation) { d.Since = "" }, "Since"},
		{"blank removal release", func(d *Deprecation) { d.RemovedIn = "" }, "RemovedIn"},
		{"removed in the same minor release", func(d *Deprecation) { d.RemovedIn = "1.4" }, "RemovedIn"},
		{"removed before it was deprecated", func(d *Deprecation) { d.RemovedIn = "1.3" }, "RemovedIn"},
		{"removed in a later major release", func(d *Deprecation) { d.RemovedIn = "2.0" }, ""},
		{"blank deadline", func(d *Deprecation) { d.RemovedAfter = "" }, "RemovedAfter"},
		{"deadline under 90 days", func(d *Deprecation) { d.RemovedAfter = "2027-03-01" }, "90 days"},
		{"deadline not a date", func(d *Deprecation) { d.RemovedAfter = "next spring" }, "RemovedAfter"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := validRow()
			tc.change(&row)
			err := validateDeprecations([]Deprecation{row})
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("valid row refused: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want one naming %q", err, tc.wantErr)
			}
		})
	}
}

// TestNoDeprecatedSurfaceWasRemovedEarly: a row stays in the table until its removal ships, so every
// surface a row lists must still be read by the code. The real table's config keys and variables are
// checked against Config; the CLI rows are checked in the cli package.
func TestNoDeprecatedSurfaceWasRemovedEarly(t *testing.T) {
	if missing := missingSurfaces(deprecations, configSurfaceExists); len(missing) != 0 {
		t.Fatalf("deprecated surfaces no longer read by the code, though their removal is not shipped: %v", missing)
	}
	alive := validRow()
	alive.Surface = "logging.level"
	gone := validRow()
	gone.Surface = "storage.never_existed"
	goneVariable := validRow()
	goneVariable.Kind, goneVariable.Surface = KindEnvVar, "HOARDDB_NEVER_EXISTED"
	liveVariable := validRow()
	liveVariable.Kind, liveVariable.Surface = KindEnvVar, "HOARDDB_LOG_LEVEL"
	got := missingSurfaces([]Deprecation{alive, gone, goneVariable, liveVariable}, configSurfaceExists)
	want := []Deprecation{gone, goneVariable}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("missing surfaces = %v, want %v", got, want)
	}
}
