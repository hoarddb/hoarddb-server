package main

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/server"
)

// scriptedTerminal answers the first-start prompt from a fixed list and
// records every prompt it was shown, so a test drives the interactive path
// without a real terminal.
type scriptedTerminal struct {
	interactive bool
	// operatorTTY says whether the operator's output (stderr) is a terminal,
	// the one place a first start may show a secret.
	operatorTTY bool
	answers     []string
	prompts     []string
}

func (terminal *scriptedTerminal) Interactive() bool { return terminal.interactive }

func (terminal *scriptedTerminal) OperatorOutIsTerminal() bool { return terminal.operatorTTY }

func (terminal *scriptedTerminal) ReadPassword(prompt string) (string, error) {
	terminal.prompts = append(terminal.prompts, prompt)
	if len(terminal.answers) == 0 {
		return "", errors.New("scripted terminal: no answer left")
	}
	answer := terminal.answers[0]
	terminal.answers = terminal.answers[1:]
	return answer, nil
}

// noTerminal is a first start with nobody at the keyboard: a service manager,
// a container, or a test.
func noTerminal() firstStartTerminal { return &scriptedTerminal{} }

// reloadConfig reads the configuration again for a restart in the same
// working directory, as a second process would, and makes it a one-node cluster
// again: cluster mode is the only layout this release starts (A3-cmd).
func reloadConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("config.Load (restart): %v", err)
	}
	clusterModeConfig(cfg)
	return cfg
}

// requireRootAuthenticates starts the server again on cfg's data directory and
// checks the root user's password against the cluster's replicated user table.
func requireRootAuthenticates(t *testing.T, cfg *config.Config, password string) {
	t.Helper()
	srv, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("prepare (restart): %v", err)
	}
	assertRootAuthenticates(t, srv, cfg.Server.RootUser, password)
}

// assertRootAuthenticates starts srv and fails unless username logs in with password. A one-node
// cluster keeps its users in its own log, so they are readable only from a started node, and the
// first administrator is committed just after the start: the check polls instead of racing the
// root task (cluster-always-on spec 7.3, step A3-cmd).
func assertRootAuthenticates(t *testing.T, srv *server.Service, username, password string) {
	t.Helper()
	if err := srv.Start(); err != nil {
		t.Fatalf("starting the server: %v", err)
	}
	t.Cleanup(func() {
		if err := srv.Stop(); err != nil {
			t.Errorf("stopping the server: %v", err)
		}
	})
	awaitRootLogin(t, srv, username, password)
}

// awaitRootLogin waits until username logs in with password, for the length a first start needs to
// commit the cluster's first administrator through its own log.
func awaitRootLogin(t *testing.T, srv *server.Service, username, password string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ok, err := srv.Auth().VerifyUser(username, password)
		if err == nil && ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%q does not authenticate with its password: ok=%v err=%v", username, ok, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// startedOnceWithRoot runs srv until the cluster's first administrator logs in, then stops it. A
// stop right after Start can leave a one-node cluster with no users yet, and the restart a test
// then prepares would create its administrator from whatever password it was given.
func startedOnceWithRoot(t *testing.T, srv *server.Service, username, password string) {
	t.Helper()
	if err := srv.Start(); err != nil {
		t.Fatalf("starting the server: %v", err)
	}
	awaitRootLogin(t, srv, username, password)
	if err := srv.Stop(); err != nil {
		t.Fatalf("stopping the server: %v", err)
	}
}

// filesHolding walks the whole of dir and returns every regular file whose
// bytes contain secret.
func filesHolding(t *testing.T, dir, secret string) []string {
	t.Helper()
	var holding []string
	walkErr := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		contents, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(contents, []byte(secret)) {
			holding = append(holding, path)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("walk %s: %v", dir, walkErr)
	}
	return holding
}

// with require_root_password on, a first start with no supplied
// password refuses, names HOARDDB_ROOT_PASSWORD, and writes nothing. A
// terminal does not satisfy it: the setting is for unattended nodes.
func TestRequireRootPasswordRefusesWithoutOne(t *testing.T) {
	for _, terminal := range []*scriptedTerminal{
		{},
		{interactive: true, answers: []string{"typed-root-password-1", "typed-root-password-1"}},
	} {
		name := "no terminal"
		if terminal.interactive {
			name = "terminal"
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv("HOARDDB_REQUIRE_ROOT_PASSWORD", "true")
			cfg := loadStartConfig(t)

			srv, err := prepare(cfg, discardSlog(), io.Discard, terminal)
			if err == nil {
				_ = srv.Stop()
				t.Fatal("prepare started with require_root_password on and no password supplied; want a refusal")
			}
			if !strings.Contains(err.Error(), "HOARDDB_ROOT_PASSWORD") {
				t.Errorf("refusal does not name HOARDDB_ROOT_PASSWORD: %v", err)
			}
			if !strings.Contains(err.Error(), "docker run -e HOARDDB_ROOT_PASSWORD=") {
				t.Errorf("refusal does not name the container form: %v", err)
			}
			if len(terminal.prompts) > 0 {
				t.Errorf("require_root_password asked on the terminal (%q); it must refuse instead", terminal.prompts)
			}
			for _, name := range []string{server.UsersFileName, "cluster.token", "root.password"} {
				if _, statErr := os.Stat(filepath.Join(cfg.Storage.DataDir, name)); !errors.Is(statErr, fs.ErrNotExist) {
					t.Errorf("the refused start wrote %s (stat: %v)", name, statErr)
				}
			}
		})
	}

	t.Run("password supplied", func(t *testing.T) {
		t.Setenv("HOARDDB_REQUIRE_ROOT_PASSWORD", "true")
		t.Setenv("HOARDDB_ROOT_PASSWORD", "supplied-root-password")
		cfg := loadStartConfigKeepingPassword(t)
		srv, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
		if err != nil {
			t.Fatalf("prepare with require_root_password and a supplied password: %v", err)
		}
		if err := srv.Stop(); err != nil {
			t.Fatalf("stop server: %v", err)
		}
	})
}

// an interactive first start with no configured password asks for
// one twice, keeps only its hash, and refuses (writing nothing) when the two
// entries differ.
func TestInteractiveFirstStartPromptsTwice(t *testing.T) {
	t.Run("matching entries", func(t *testing.T) {
		const chosen = "chosen-at-the-terminal-0459"
		cfg := loadStartConfig(t)
		terminal := &scriptedTerminal{interactive: true, answers: []string{chosen, chosen}}

		var banner bytes.Buffer
		srv, err := prepare(cfg, discardSlog(), &banner, terminal)
		if err != nil {
			t.Fatalf("prepare (interactive first start): %v", err)
		}
		// The node runs once, until its administrator exists, so the restart below is the
		// restart of a node that has a cluster state; a prepared but never started node has
		// none (A3-cmd).
		startedOnceWithRoot(t, srv, "admin", chosen)
		if len(terminal.prompts) != 2 {
			t.Fatalf("the interactive first start prompted %d times (%q), want 2", len(terminal.prompts), terminal.prompts)
		}
		if strings.Contains(banner.String(), chosen) {
			t.Errorf("the typed password was echoed to the operator output:\n%s", banner.String())
		}
		if holding := filesHolding(t, cfg.Storage.DataDir, chosen); len(holding) > 0 {
			t.Errorf("the typed root password is stored in plain text: %v", holding)
		}
		requireRootAuthenticates(t, reloadConfig(t), chosen)
	})

	t.Run("mismatched entries", func(t *testing.T) {
		cfg := loadStartConfig(t)
		terminal := &scriptedTerminal{interactive: true, answers: []string{"first-entry-0459-a", "second-entry-0459-b"}}

		srv, err := prepare(cfg, discardSlog(), io.Discard, terminal)
		if err == nil {
			_ = srv.Stop()
			t.Fatalf("prepare accepted two different entries (prompts %q); want a refusal", terminal.prompts)
		}
		if !strings.Contains(err.Error(), "did not match") {
			t.Errorf("mismatch refusal does not say the entries did not match: %v", err)
		}
		if len(terminal.prompts) != 2 {
			t.Errorf("prompted %d times, want 2", len(terminal.prompts))
		}
		if _, statErr := os.Stat(cfg.Storage.DataDir); !errors.Is(statErr, fs.ErrNotExist) {
			t.Errorf("a refused prompt wrote %s (stat: %v), and the refusal comes before the data directory is created", cfg.Storage.DataDir, statErr)
		}
	})
}

// loadStartConfigKeepingPassword is loadStartConfig for a test that set
// HOARDDB_ROOT_PASSWORD itself: it keeps that value instead of clearing it.
func loadStartConfigKeepingPassword(t *testing.T) *config.Config {
	t.Helper()
	password := os.Getenv("HOARDDB_ROOT_PASSWORD")
	cfg := loadStartConfig(t)
	t.Setenv("HOARDDB_ROOT_PASSWORD", password)
	cfg.Server.RootPassword = password
	return cfg
}
