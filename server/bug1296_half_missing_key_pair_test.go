package server

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bug1296StartedNode starts a one-node ring on a new data directory, stops it, and returns its
// configuration and the two files of its key pair.
func bug1296StartedNode(t *testing.T, cfg *config.Config) (keyPath, certPath string) {
	t.Helper()
	cfg.Server.NodeID = "half-pair"
	cfg.Cluster.Enabled = true
	cfg.Metrics.Enabled, cfg.Audit.Enabled = false, false
	bug1296Start(t, cfg)
	keyDir := filepath.Join(cfg.Storage.DataDir, "keys")
	return filepath.Join(keyDir, "server.key"), filepath.Join(keyDir, "server.crt")
}

func bug1296Start(t *testing.T, cfg *config.Config) {
	t.Helper()
	service, err := NewService(cfg, firstStartLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := service.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// TestBug1296StartRefusesHalfAKeyPairBesideExistingState: a node that has run and lost one file of
// its key pair is not given a new identity, which every peer and pinned client would refuse. The
// start names the missing file and the fix, and leaves the other file as it was.
func TestBug1296StartRefusesHalfAKeyPairBesideExistingState(t *testing.T) {
	plaintext := func(t *testing.T) *config.Config {
		cfg := config.DefaultConfig()
		cfg.Storage.DataDir = t.TempDir()
		return cfg
	}
	sealed := func(t *testing.T) *config.Config { return firstStartKeyfileConfig(t, t.TempDir()) }
	cases := []struct {
		name    string
		config  func(*testing.T) *config.Config
		loseKey bool
	}{
		{"plaintext node without its key", plaintext, true},
		{"plaintext node without its certificate", plaintext, false},
		{"sealing node without its key", sealed, true},
		{"sealing node without its certificate", sealed, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.config(t)
			keyPath, certPath := bug1296StartedNode(t, cfg)
			lost, kept := certPath, keyPath
			if tc.loseKey {
				lost, kept = keyPath, certPath
			}
			before, err := os.ReadFile(kept)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(lost); err != nil {
				t.Fatal(err)
			}

			service, err := NewService(cfg, firstStartLogger())
			if err == nil {
				if stopErr := service.Stop(); stopErr != nil {
					t.Errorf("Stop: %v", stopErr)
				}
				t.Error("the node started with a new identity, want a refusal")
			} else {
				for _, want := range []string{lost + " is missing", "restore", "backup"} {
					if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(want)) {
						t.Errorf("error %q does not mention %q", err, want)
					}
				}
			}
			after, err := os.ReadFile(kept)
			if err != nil || string(after) != string(before) {
				t.Errorf("%s was replaced (read error %v)", kept, err)
			}
			if _, err := os.Stat(lost); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("%s was made again (stat error %v)", lost, err)
			}
		})
	}
}

// TestBug1296AFirstStartStoppedBetweenTheTwoFilesIsMadeAgain: half a pair beside nothing else is
// a first start that stopped between its two writes (a sealing node writes the certificate first,
// any other the key), so the node still starts without help.
func TestBug1296AFirstStartStoppedBetweenTheTwoFilesIsMadeAgain(t *testing.T) {
	for _, tc := range []struct{ name, written string }{
		{"only the certificate was written", "server.crt"},
		{"only the key was written", "server.key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			identity, err := transport.NewEd25519Identity()
			if err != nil {
				t.Fatal(err)
			}
			contents := identity.KeyPEM
			if tc.written == "server.crt" {
				contents = identity.CertPEM
			}
			cfg := config.DefaultConfig()
			cfg.Storage.DataDir = t.TempDir()
			firstStartTouch(t, filepath.Join(cfg.Storage.DataDir, "keys", tc.written), string(contents))
			bug1296StartedNode(t, cfg)
		})
	}
}

// TestBug1296MovingBothFilesAsideStillMakesANewIdentity: the documented way to replace an identity
// on purpose keeps working on a node that has run.
func TestBug1296MovingBothFilesAsideStillMakesANewIdentity(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	keyPath, certPath := bug1296StartedNode(t, cfg)
	for _, path := range []string{keyPath, certPath} {
		if err := os.Rename(path, path+".old"); err != nil {
			t.Fatal(err)
		}
	}
	bug1296Start(t, cfg)
}
