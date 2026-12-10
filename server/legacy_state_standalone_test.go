package server

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// legacyStateFileName is the file the previous build kept a node's positions in. Its fate is a
// property of the data directory, not of the cluster (BUG-0216), so every start pays it attention:
// these two tests run a start the way this release starts a node, as a one-member cluster
// (cluster-always-on spec 7.3, step A3; the names are the ones A3's deletion inventory knows).

const legacyStateFileName = "replication_state.bson"

// TestAStandaloneStartImportsAndDeletesTheLegacyStateFile is BUG-0216: a start over a
// replication_state.bson left by the previous build imports its positions into the node store and
// deletes the file, and the positions are still there for a restart.
func TestAStandaloneStartImportsAndDeletesTheLegacyStateFile(t *testing.T) {
	dataDir := t.TempDir()
	statePath := filepath.Join(dataDir, legacyStateFileName)
	fixture, err := os.ReadFile(filepath.Join("testdata", "replication_state_before_positions.bson"))
	if err != nil {
		t.Fatalf("reading the legacy state fixture: %v", err)
	}
	if err := os.WriteFile(statePath, fixture, 0o644); err != nil {
		t.Fatalf("installing the legacy state fixture: %v", err)
	}

	firstCfg, firstPorts := clusterTestConfig(t)
	firstCfg.Storage.DataDir = dataDir
	first, err := NewService(firstCfg, quietLogger())
	if err != nil {
		t.Fatalf("a start over a readable legacy state file: %v", err)
	}
	first.driverListener, first.internodeListener = firstPorts.driver, firstPorts.internode
	if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the start left the legacy state file in place: %v", err)
	}
	if leftovers, err := filepath.Glob(filepath.Join(dataDir, legacyStateFileName+"*")); err != nil || len(leftovers) != 0 {
		t.Errorf("the data directory keeps a copy of the legacy state after a start: %v (%v)", leftovers, err)
	}
	requireLegacyFixturePositionsStored(t, first.core.kv, "first start")
	if err := first.Stop(); err != nil {
		t.Fatalf("stopping the first node: %v", err)
	}

	secondCfg, secondPorts := clusterTestConfig(t)
	secondCfg.Storage.DataDir = dataDir
	second, err := NewService(secondCfg, quietLogger())
	if err != nil {
		t.Fatalf("the second start: %v", err)
	}
	second.driverListener, second.internodeListener = secondPorts.driver, secondPorts.internode
	stopService(t, second)
	if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the second start found a legacy state file: %v", err)
	}
	requireLegacyFixturePositionsStored(t, second.core.kv, "second start")
}

// TestAStandaloneStartStopsOverAnUnreadableLegacyStateFile is BUG-0216's second claim: an unreadable
// file stops a start with the same refusal a clustered start gives — the path, what the positions
// are for, and the mv remedy — and the server leaves the file where it is.
func TestAStandaloneStartStopsOverAnUnreadableLegacyStateFile(t *testing.T) {
	dataDir := t.TempDir()
	statePath := filepath.Join(dataDir, legacyStateFileName)
	unreadable := []byte("this is not a BSON document")
	if err := os.WriteFile(statePath, unreadable, 0o644); err != nil {
		t.Fatalf("writing the unreadable state file: %v", err)
	}

	cfg, ports := clusterTestConfig(t)
	cfg.Storage.DataDir = dataDir
	service, err := NewService(cfg, quietLogger())
	if err == nil {
		service.driverListener, service.internodeListener = ports.driver, ports.internode
		if stopErr := service.Stop(); stopErr != nil {
			t.Logf("stopping the node that should not have started: %v", stopErr)
		}
		t.Fatal("a start over an unreadable legacy state file went ahead")
	}
	for _, want := range []string{
		statePath,
		"snapshot positions",
		"applied twice",
		"mv " + statePath + " " + statePath + ".unreadable",
		"encrypted",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q:\n%v", want, err)
		}
	}
	if kept, readErr := os.ReadFile(statePath); readErr != nil || string(kept) != string(unreadable) {
		t.Errorf("the refused start did not leave the file as it was: %q, %v", kept, readErr)
	}
	if _, statErr := os.Stat(statePath + ".unreadable"); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("the server moved the file aside itself; that is the operator's decision: %v", statErr)
	}
}
