package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestTheRemovedAuthModeKeysAreRefused: the two settings that only tuned the earlier replicated
// mode's copy of the user store are refused by name from the environment and from the file,
// rather than accepted and ignored now that nothing reads them. Break: drop a row from
// removedAuthKeys.
func TestTheRemovedAuthModeKeysAreRefused(t *testing.T) {
	envCases := []struct {
		env   string
		value string
		want  []string
	}{
		{
			env:   "HOARDDB_AUTH_CONFIG_MAX_STALENESS",
			value: "600",
			want:  []string{"auth.auth_config_max_staleness_seconds", "HOARDDB_AUTH_CONFIG_MAX_STALENESS", "restart this node"},
		},
		{
			env:   "HOARDDB_AUTH_MASTER_RETRY",
			value: "9",
			want:  []string{"auth.auth_master_retry_seconds", "HOARDDB_AUTH_MASTER_RETRY", "restart this node"},
		},
	}
	for _, tc := range envCases {
		t.Run("environment/"+tc.env, func(t *testing.T) {
			t.Setenv(tc.env, tc.value)
			_, err := Load("")
			if err == nil {
				t.Fatalf("Load accepted %s=%s, which no code reads", tc.env, tc.value)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal %q does not contain %q", err, want)
				}
			}
		})
	}

	fileCases := []struct {
		header  string
		content string
		want    []string
	}{
		{
			header:  "the staleness bound",
			content: "auth:\n  auth_config_max_staleness_seconds: 600\n",
			want:    []string{"auth.auth_config_max_staleness_seconds", "HOARDDB_AUTH_CONFIG_MAX_STALENESS"},
		},
		{
			header:  "the master retry",
			content: "auth:\n  auth_master_retry_seconds: 9\n",
			want:    []string{"auth.auth_master_retry_seconds", "HOARDDB_AUTH_MASTER_RETRY"},
		},
	}
	for _, tc := range fileCases {
		t.Run("file/"+tc.header, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}
			_, err := Load(path)
			if err == nil {
				t.Fatal("Load accepted a key this build does not read")
			}
			for _, want := range append(tc.want, path, "line 2") {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal %q does not contain %q", err, want)
				}
			}
		})
	}
}
