package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func writeYAML(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hoarddb.yaml")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestZeroConfigDefaults(t *testing.T) {
	t.Setenv("HOARDDB_DATA_DIR", "")
	t.Setenv("HOARDDB_ROOT_USER", "")
	t.Setenv("HOARDDB_ROOT_PASSWORD", "")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Storage.DataDir != "./data" {
		t.Errorf("data_dir default = %q, want ./data (a no-argument start must not need /data)", cfg.Storage.DataDir)
	}
	if cfg.Server.RootUser != "admin" {
		t.Errorf("root user default = %q, want admin", cfg.Server.RootUser)
	}
}

func TestAuthDefaults(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Auth.AuthMaxDerivations != runtime.GOMAXPROCS(0) {
		t.Errorf("auth_max_derivations = %d, want GOMAXPROCS=%d", cfg.Auth.AuthMaxDerivations, runtime.GOMAXPROCS(0))
	}
}

// TestPProfEnabledEnvOverride proves that HOARDDB_PPROF_ENABLED
// reaches cfg.Debug.PProfEnabled through applyEnvOverrides with the same
// setBool semantics as every other boolean env var — any non-empty value
// overrides the YAML ("true"/"1"/"yes" is true, anything else false), and an
// empty value leaves the YAML or default in place.
func TestPProfEnabledEnvOverride(t *testing.T) {
	cases := []struct {
		name string
		env  string
		yaml string
		want bool
	}{
		{name: "env true enables pprof with no debug section", env: "true", yaml: "", want: true},
		{name: "env 1 enables pprof with no debug section", env: "1", yaml: "", want: true},
		{name: "env 0 leaves the default off", env: "0", yaml: "", want: false},
		{name: "empty env leaves the default off", env: "", yaml: "", want: false},
		{name: "empty env keeps the yaml true", env: "", yaml: "debug:\n  pprof_enabled: true\n", want: true},
		{name: "env 0 overrides the yaml true", env: "0", yaml: "debug:\n  pprof_enabled: true\n", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOARDDB_PPROF_ENABLED", tc.env)
			configPath := ""
			if tc.yaml != "" {
				configPath = writeYAML(t, tc.yaml)
			}
			cfg, err := Load(configPath)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.Debug.PProfEnabled != tc.want {
				t.Fatalf("debug.pprof_enabled = %v with HOARDDB_PPROF_ENABLED=%q, want %v", cfg.Debug.PProfEnabled, tc.env, tc.want)
			}
		})
	}
}

// TestANonIntegerEnvironmentValueIsRefused: a value that does not
// parse used to leave the setting on its default with no message.
func TestANonIntegerEnvironmentValueIsRefused(t *testing.T) {
	cases := []struct {
		variable string
		value    string
		wantType string
	}{
		{"HOARDDB_MEMTABLE_MB", "abc", "whole number"},
		{"HOARDDB_MEMTABLE_MB", "64.5", "whole number"},
		{"HOARDDB_MEMTABLE_MB", "64MB", "whole number"},
		{"HOARDDB_REPLICATION_FACTOR", "3 ", "whole number"},
		{"HOARDDB_RESTORE_DISK_HEADROOM_MULTIPLIER", "lots", "number"},
		{"HOARDDB_AUTO_REBALANCE", "maybe", "true or false"},
		{"HOARDDB_METRICS_ENABLED", "enabled", "true or false"},
	}
	for _, tc := range cases {
		t.Run(tc.variable+"="+tc.value, func(t *testing.T) {
			t.Setenv(tc.variable, tc.value)
			_, err := Load("")
			if err == nil {
				t.Fatalf("Load accepted %s=%q, want an error", tc.variable, tc.value)
			}
			for _, want := range []string{tc.variable, `"` + tc.value + `"`, tc.wantType, "unset it"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err.Error(), want)
				}
			}
		})
	}
}

// TestEveryBadEnvironmentValueIsReportedAtOnce keeps one start from needing
// one restart per typo.
func TestEveryBadEnvironmentValueIsReportedAtOnce(t *testing.T) {
	t.Setenv("HOARDDB_MAX_CONNS", "many")
	t.Setenv("HOARDDB_AUTH_MAX_DERIVATIONS", "1h")
	_, err := Load("")
	if err == nil {
		t.Fatal("Load accepted two bad variables")
	}
	for _, want := range []string{"HOARDDB_MAX_CONNS", "HOARDDB_AUTH_MAX_DERIVATIONS"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err.Error(), want)
		}
	}
}

func TestBooleanEnvironmentSpellings(t *testing.T) {
	cases := map[string]bool{"true": true, "1": true, "yes": true, "false": false, "0": false, "no": false}
	for spelling, want := range cases {
		t.Run(spelling, func(t *testing.T) {
			t.Setenv("HOARDDB_AUTO_REBALANCE", spelling)
			cfg, err := Load("")
			if err != nil {
				t.Fatalf("Load rejected %q: %v", spelling, err)
			}
			if cfg.Server.AutoRebalance != want {
				t.Errorf("AutoRebalance = %v for %q, want %v", cfg.Server.AutoRebalance, spelling, want)
			}
		})
	}
}

// TestCustomTLSModeIsRefusedOrServesTheConfiguredCertificate:
// Custom TLS is not built: a node serves the certificate it generated,
// whatever the tls settings say. A setting that is read and then ignored is a
// protection the operator believes in and does not have, so loading refuses
// it with a message that says so and what to use instead. The environment
// and the YAML file are both checked, because both reach the fields.
func TestCustomTLSModeIsRefusedOrServesTheConfiguredCertificate(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		yaml string
		// refusalNames is the variable the refusal must name; empty means
		// the configuration must load.
		refusalNames string
	}{
		{name: "default"},
		{name: "auto from the environment", env: map[string]string{"HOARDDB_TLS_MODE": "auto"}},
		{name: "custom from the environment", env: map[string]string{"HOARDDB_TLS_MODE": "custom"}, refusalNames: "HOARDDB_TLS_MODE"},
		{name: "custom from YAML", yaml: "tls:\n  mode: custom\n", refusalNames: "HOARDDB_TLS_MODE"},
		{name: "an unknown mode", env: map[string]string{"HOARDDB_TLS_MODE": "strict"}, refusalNames: "HOARDDB_TLS_MODE"},
		{name: "a certificate with auto", env: map[string]string{"HOARDDB_TLS_CERT": "/etc/hoarddb/server.crt"}, refusalNames: "HOARDDB_TLS_CERT"},
		{name: "a key with auto", env: map[string]string{"HOARDDB_TLS_KEY": "/etc/hoarddb/server.key"}, refusalNames: "HOARDDB_TLS_KEY"},
		{name: "a CA with auto", yaml: "tls:\n  ca: /etc/hoarddb/ca.crt\n", refusalNames: "HOARDDB_TLS_CA"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, variable := range []string{"HOARDDB_TLS_MODE", "HOARDDB_TLS_CERT", "HOARDDB_TLS_KEY", "HOARDDB_TLS_CA"} {
				t.Setenv(variable, tc.env[variable])
			}
			configPath := ""
			if tc.yaml != "" {
				configPath = writeYAML(t, tc.yaml)
			}
			_, err := Load(configPath)
			if tc.refusalNames == "" {
				if err != nil {
					t.Fatalf("Load refused a configuration that serves what it says: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("Load accepted a tls setting that nothing reads; the node would serve its own certificate and warn nobody")
			}
			for _, want := range []string{tc.refusalNames, "not available in this version", "--key-id"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal %q does not contain %q", err.Error(), want)
				}
			}
		})
	}
}

// TestPProfSamplingKnobs: the block and mutex sampling rates default to 1 ms and 1 in 100,
// read their variables as whole numbers, and refuse text the way the other numeric
// variables do.
func TestPProfSamplingKnobs(t *testing.T) {
	t.Setenv("HOARDDB_PPROF_BLOCK_RATE_NS", "")
	t.Setenv("HOARDDB_PPROF_MUTEX_FRACTION", "")
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Debug.PProfBlockRateNS != 1000000 || cfg.Debug.PProfMutexFraction != 100 {
		t.Fatalf("defaults = %d ns and 1 in %d, want 1000000 and 100", cfg.Debug.PProfBlockRateNS, cfg.Debug.PProfMutexFraction)
	}
	t.Setenv("HOARDDB_PPROF_BLOCK_RATE_NS", "0")
	t.Setenv("HOARDDB_PPROF_MUTEX_FRACTION", "5")
	cfg, err = Load("")
	if err != nil || cfg.Debug.PProfBlockRateNS != 0 || cfg.Debug.PProfMutexFraction != 5 {
		t.Fatalf("env 0 and 5 gave %+v, %v", cfg.Debug, err)
	}
	for _, name := range []string{"HOARDDB_PPROF_BLOCK_RATE_NS", "HOARDDB_PPROF_MUTEX_FRACTION"} {
		t.Setenv("HOARDDB_PPROF_BLOCK_RATE_NS", "")
		t.Setenv("HOARDDB_PPROF_MUTEX_FRACTION", "")
		t.Setenv(name, "fast")
		if _, err := Load(""); err == nil || !strings.Contains(err.Error(), name) {
			t.Fatalf("%s=fast must be refused naming the variable, got %v", name, err)
		}
	}
}
