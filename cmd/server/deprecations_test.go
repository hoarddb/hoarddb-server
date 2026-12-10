package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestEachDeprecatedSettingInUseIsLoggedAsAWarning: the server log carries the one line of each deprecated
// key or variable it found, at WARN, with the replacement and the date it stops.
func TestEachDeprecatedSettingInUseIsLoggedAsAWarning(t *testing.T) {
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, nil))
	inUse := []config.Deprecation{
		{Surface: "storage.old_setting", Kind: config.KindConfigKey, Since: "1.4", ShippedOn: "2027-01-10", RemovedIn: "1.5", RemovedAfter: "2027-04-10", Replacement: "storage.new_setting"},
		{Surface: "HOARDDB_OLD_THING", Kind: config.KindEnvVar, Since: "1.4", ShippedOn: "2027-01-10", RemovedIn: "1.5", RemovedAfter: "2027-04-10", Replacement: "HOARDDB_NEW_THING"},
	}
	logDeprecatedSettings(logger, inUse)
	text := logged.String()
	if strings.Count(text, "level=WARN") != 2 {
		t.Fatalf("want two WARN lines, got %q", text)
	}
	for _, part := range []string{"storage.new_setting", "HOARDDB_NEW_THING", "2027-04-10"} {
		if !strings.Contains(text, part) {
			t.Errorf("log %q does not contain %q", text, part)
		}
	}
	logged.Reset()
	logDeprecatedSettings(logger, nil)
	if logged.Len() != 0 {
		t.Errorf("nothing in use logged %q", logged.String())
	}
}
