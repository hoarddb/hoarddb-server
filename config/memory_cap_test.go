package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMemoryCapMBReadsYAMLAndEnvironmentAndRefusesNegative(t *testing.T) {
	if got := DefaultConfig().Storage.MemoryCapMB; got != 0 {
		t.Fatalf("an unset cap is %d, want 0 (the server then takes a quarter of the machine's memory)", got)
	}
	file := filepath.Join(t.TempDir(), "hoarddb.yaml")
	if err := os.WriteFile(file, []byte("storage:\n  memory_cap_mb: 512\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOARDDB_MEMORY_CAP_MB", "")
	cfg, err := Load(file)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Storage.MemoryCapMB != 512 {
		t.Fatalf("memory_cap_mb from YAML = %d, want 512", cfg.Storage.MemoryCapMB)
	}
	t.Setenv("HOARDDB_MEMORY_CAP_MB", "1024")
	cfg, err = Load(file)
	if err != nil {
		t.Fatalf("Load with the environment set: %v", err)
	}
	if cfg.Storage.MemoryCapMB != 1024 {
		t.Fatalf("HOARDDB_MEMORY_CAP_MB did not override the file: %d, want 1024", cfg.Storage.MemoryCapMB)
	}
	cfg = DefaultConfig()
	cfg.Storage.MemoryCapMB = -1
	err = cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "storage.memory_cap_mb is -1") || !strings.Contains(err.Error(), "25%") {
		t.Fatalf("Validate with a negative cap = %v, want the refusal naming the key and the default", err)
	}
}
