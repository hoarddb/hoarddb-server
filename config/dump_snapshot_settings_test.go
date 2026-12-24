package config

import (
	"os"
	"path/filepath"
	"testing"
)

// TestDumpSnapshotSettingsDefaultsEnvAndClamp pins query.dump_snapshots_max,
// query.dump_snapshot_max_age_seconds, query.dump_snapshot_idle_seconds and
// query.dump_snapshot_max_writes: their defaults, environment names, YAML names and the
// clamp of each range on load.
func TestDumpSnapshotSettingsDefaultsEnvAndClamp(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	defaults := []struct {
		name string
		got  int
		want int
	}{
		{"dump_snapshots_max", cfg.Query.DumpSnapshotsMax, 4},
		{"dump_snapshot_max_age_seconds", cfg.Query.DumpSnapshotMaxAgeSeconds, 1800},
		{"dump_snapshot_idle_seconds", cfg.Query.DumpSnapshotIdleSeconds, 60},
		{"dump_snapshot_max_writes", cfg.Query.DumpSnapshotMaxWrites, 2_000_000},
	}
	for _, row := range defaults {
		if row.got != row.want {
			t.Errorf("default query.%s = %d, want %d", row.name, row.got, row.want)
		}
	}

	cases := []struct {
		name  string
		env   string
		value string
		want  int
	}{
		{"max set", "HOARDDB_QUERY_DUMP_SNAPSHOTS_MAX", "8", 8},
		{"max zero clamps to one", "HOARDDB_QUERY_DUMP_SNAPSHOTS_MAX", "0", 1},
		{"max large clamps to 64", "HOARDDB_QUERY_DUMP_SNAPSHOTS_MAX", "100", 64},
		{"max age set", "HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_AGE_SECONDS", "120", 120},
		{"max age low clamps to 60", "HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_AGE_SECONDS", "1", 60},
		{"max age high clamps to 86400", "HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_AGE_SECONDS", "999999", 86400},
		{"idle set", "HOARDDB_QUERY_DUMP_SNAPSHOT_IDLE_SECONDS", "30", 30},
		{"idle low clamps to 10", "HOARDDB_QUERY_DUMP_SNAPSHOT_IDLE_SECONDS", "1", 10},
		{"idle high clamps to 3600", "HOARDDB_QUERY_DUMP_SNAPSHOT_IDLE_SECONDS", "99999", 3600},
		{"writes set", "HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_WRITES", "50000", 50000},
		{"writes low clamps to 10000", "HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_WRITES", "1", 10000},
		{"writes high clamps to 100000000", "HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_WRITES", "999999999", 100000000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.env, tc.value)
			cfg, err := Load("")
			if err != nil {
				t.Fatalf("Load with %s=%s: %v", tc.env, tc.value, err)
			}
			got := map[string]int{
				"HOARDDB_QUERY_DUMP_SNAPSHOTS_MAX":            cfg.Query.DumpSnapshotsMax,
				"HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_AGE_SECONDS": cfg.Query.DumpSnapshotMaxAgeSeconds,
				"HOARDDB_QUERY_DUMP_SNAPSHOT_IDLE_SECONDS":    cfg.Query.DumpSnapshotIdleSeconds,
				"HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_WRITES":      cfg.Query.DumpSnapshotMaxWrites,
			}[tc.env]
			if got != tc.want {
				t.Errorf("%s=%s: %s = %d, want %d", tc.env, tc.value, tc.env, got, tc.want)
			}
		})
	}

	path := filepath.Join(t.TempDir(), "config.yaml")
	content := []byte("query:\n  dump_snapshots_max: 9\n  dump_snapshot_max_age_seconds: 120\n  dump_snapshot_idle_seconds: 30\n  dump_snapshot_max_writes: 50000\n")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err = Load(path)
	if err != nil {
		t.Fatalf("Load file: %v", err)
	}
	if cfg.Query.DumpSnapshotsMax != 9 || cfg.Query.DumpSnapshotMaxAgeSeconds != 120 || cfg.Query.DumpSnapshotIdleSeconds != 30 || cfg.Query.DumpSnapshotMaxWrites != 50000 {
		t.Errorf("file settings read %+v, want max 9, max age 120, idle 30, writes 50000", cfg.Query)
	}
}
