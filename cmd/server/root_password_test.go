package main

import (
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/server"
)

// BUG-0504 follow-up: a refused password from HOARDDB_ROOT_PASSWORD_FILE must
// name that setting, not HOARDDB_ROOT_PASSWORD, because the operator set the
// file and the refusal has to point at the value they can change.
func TestShortRootPasswordFileRefusalNamesTheFileSetting(t *testing.T) {
	secret := filepath.Join(t.TempDir(), "root-password")
	if err := os.WriteFile(secret, []byte("abc\n"), 0600); err != nil {
		t.Fatalf("write secret file: %v", err)
	}
	t.Setenv("HOARDDB_ROOT_PASSWORD_FILE", secret)
	cfg := loadStartConfig(t)

	_, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err == nil {
		t.Fatal("prepare seeded a 3-character root password from HOARDDB_ROOT_PASSWORD_FILE; want a refusal")
	}
	if !strings.Contains(err.Error(), "HOARDDB_ROOT_PASSWORD_FILE") {
		t.Fatalf("refusal %q does not name HOARDDB_ROOT_PASSWORD_FILE", err)
	}
}

// BUG-0889: a first start refused for a short root password from the setting
// must leave the data directory as it found it. The length is measured before
// the keystore, the store and auth.token.key are written, not at the seed.
func TestAShortRootPasswordStartWritesNothing(t *testing.T) {
	const shortPassword = "abcde"
	t.Setenv("HOARDDB_ROOT_PASSWORD", shortPassword)
	cfg := loadStartConfigKeepingPassword(t)
	dataDir := cfg.Storage.DataDir
	before := snapshotTree(t, dataDir)

	_, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err == nil {
		t.Fatalf("prepare accepted the %d-character root password from HOARDDB_ROOT_PASSWORD; want a refusal", len(shortPassword))
	}
	for _, want := range []string{"HOARDDB_ROOT_PASSWORD", "12-character minimum", "Nothing was written to " + dataDir} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not say %q", err, want)
		}
	}
	if diff := treeDifference(before, snapshotTree(t, dataDir)); diff != "" {
		t.Fatalf("a refused first start changed %s:\n%s", dataDir, diff)
	}
}

// snapshotTree records every path under dir, directories included, with a
// file's contents, so a test can prove a refusal wrote nothing. A directory
// that does not exist records nothing.
func snapshotTree(t *testing.T, dir string) map[string]string {
	t.Helper()
	tree := map[string]string{}
	walkErr := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.IsDir() {
			tree[path+"/"] = ""
			return nil
		}
		contents, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		tree[path] = string(contents)
		return nil
	})
	if walkErr != nil {
		t.Fatalf("walk %s: %v", dir, walkErr)
	}
	return tree
}

// treeDifference names every path created, removed or changed between two
// snapshots, one per line, so a failure says what the refused start wrote.
func treeDifference(before, after map[string]string) string {
	var changes []string
	for path, contents := range before {
		now, stillThere := after[path]
		switch {
		case !stillThere:
			changes = append(changes, "removed "+path)
		case now != contents:
			changes = append(changes, "changed "+path)
		}
	}
	for path := range after {
		if _, wasThere := before[path]; !wasThere {
			changes = append(changes, "created "+path)
		}
	}
	sort.Strings(changes)
	return strings.Join(changes, "\n")
}

// A restart whose HOARDDB_ROOT_PASSWORD is short still starts: users.json
// already holds the root record, so the setting is unused and only warned
// about (BUG-0889 must not turn that warning into a refusal).
func TestAShortRootPasswordOnARestartIsWarnedNotRefused(t *testing.T) {
	t.Setenv("HOARDDB_ROOT_PASSWORD", startRootPassword)
	cfg := loadStartConfigKeepingPassword(t)
	seeded, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("prepare (first start): %v", err)
	}
	if err := seeded.Stop(); err != nil {
		t.Fatalf("stop seeding server: %v", err)
	}

	t.Setenv("HOARDDB_ROOT_PASSWORD", "abcde")
	again := reloadConfig(t)
	again.Server.RootPassword = "abcde"
	restarted, err := prepare(again, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("prepare refused a restart because the unused setting is short: %v", err)
	}
	defer func() {
		if err := restarted.Stop(); err != nil {
			t.Errorf("stop restarted server: %v", err)
		}
	}()
	if ok, err := restarted.Auth().VerifyUser(again.Server.RootUser, startRootPassword); err != nil || !ok {
		t.Fatalf("the stored root record no longer authenticates: ok=%v err=%v", ok, err)
	}
}

func discardSlog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// BUG-0888: the first-start command in the docs and in the server's own
// refusals uses the placeholder '<choose one>', which is 12 characters and so
// passes the minimum-length check. A start must refuse it as a placeholder,
// before anything is written, and say how to set a real one. A password that
// merely contains an angle bracket is still a password.
func TestRootPasswordPlaceholderIsRefused(t *testing.T) {
	t.Run("from HOARDDB_ROOT_PASSWORD", func(t *testing.T) {
		t.Setenv("HOARDDB_ROOT_PASSWORD", "<choose one>")
		cfg := loadStartConfigKeepingPassword(t)

		srv, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
		if err == nil {
			_ = srv.Stop()
			t.Fatal("prepare seeded the documented placeholder '<choose one>' as the root password; want a refusal")
		}
		for _, want := range []string{"HOARDDB_ROOT_PASSWORD", "placeholder", "HOARDDB_ROOT_PASSWORD='<"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("refusal does not contain %q: %v", want, err)
			}
		}
		if _, statErr := os.Stat(server.UsersFilePath(cfg.Storage.DataDir)); !errors.Is(statErr, fs.ErrNotExist) {
			t.Errorf("the refused start wrote users.json (stat: %v)", statErr)
		}
	})

	t.Run("from the older root.password file", func(t *testing.T) {
		cfg := loadStartConfig(t)
		if err := os.MkdirAll(cfg.Storage.DataDir, 0o700); err != nil {
			t.Fatalf("create data directory: %v", err)
		}
		legacyFile := server.RootPasswordFilePath(cfg.Storage.DataDir)
		if err := os.WriteFile(legacyFile, []byte("<choose one>\n"), 0o600); err != nil {
			t.Fatalf("write the older version's root.password: %v", err)
		}

		srv, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
		if err == nil {
			_ = srv.Stop()
			t.Fatal("prepare seeded the placeholder from the older root.password file; want a refusal")
		}
		if !strings.Contains(err.Error(), legacyFile) || !strings.Contains(err.Error(), "placeholder") {
			t.Errorf("refusal names neither the file nor the placeholder: %v", err)
		}
	})
}

// BUG-0888 reopened: HOARDDB_ROOT_PASSWORD_FILE takes a path, so a refusal for
// a placeholder read from that file must not quote
// HOARDDB_ROOT_PASSWORD_FILE='<your password...>' (config.Load rejects it as a
// missing file). It names the file to rewrite and the working alternative, and
// the file fix it describes must actually start the server.
func TestRootPasswordPlaceholderInSecretFileRefusalQuotesAWorkingFix(t *testing.T) {
	secret := filepath.Join(t.TempDir(), "root_password")
	if err := os.WriteFile(secret, []byte("<choose one>\n"), 0o600); err != nil {
		t.Fatalf("write the secret file: %v", err)
	}
	t.Setenv("HOARDDB_ROOT_PASSWORD_FILE", secret)
	cfg := loadStartConfig(t)
	cfg.Server.RootPassword = "<choose one>"

	srv, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err == nil {
		_ = srv.Stop()
		t.Fatal("prepare seeded the placeholder from HOARDDB_ROOT_PASSWORD_FILE; want a refusal")
	}
	for _, want := range []string{secret, "placeholder", "HOARDDB_ROOT_PASSWORD_FILE", "HOARDDB_ROOT_PASSWORD='<"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal does not contain %q: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "HOARDDB_ROOT_PASSWORD_FILE='") {
		t.Errorf("refusal quotes a password as the value of HOARDDB_ROOT_PASSWORD_FILE, which takes a path: %v", err)
	}
	if _, statErr := os.Stat(server.UsersFilePath(cfg.Storage.DataDir)); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the refused start wrote users.json (stat: %v)", statErr)
	}

	// The fix the text names: a real password in that file, then start again.
	if err := os.WriteFile(secret, []byte("a-real-password-123\n"), 0o600); err != nil {
		t.Fatalf("rewrite the secret file: %v", err)
	}
	fixed := loadStartConfig(t)
	fixed.Server.RootPassword = "a-real-password-123"
	started, err := prepare(fixed, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("the fix the refusal names (a real password in the file) still refuses: %v", err)
	}
	if err := started.Stop(); err != nil {
		t.Errorf("stop server: %v", err)
	}
}

// BUG-0888: the placeholder check is narrow on purpose. Only a value wrapped
// in angle brackets from end to end is refused; a password that contains one
// stays valid.
func TestRootPasswordWithAngleBracketsInsideIsAccepted(t *testing.T) {
	const password = "pa<ss>word-long"
	t.Setenv("HOARDDB_ROOT_PASSWORD", password)
	cfg := loadStartConfigKeepingPassword(t)

	srv, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("prepare refused a password that only contains angle brackets: %v", err)
	}
	defer func() {
		if err := srv.Stop(); err != nil {
			t.Errorf("stop server: %v", err)
		}
	}()
	ok, err := srv.Auth().VerifyUser("admin", password)
	if err != nil || !ok {
		t.Fatalf("root does not authenticate with the password that contains angle brackets: ok=%v err=%v", ok, err)
	}
}

// seedThenStop starts a server on cfg's data directory with startRootPassword,
// so the directory holds a users.json, and stops it.
func seedThenStop(t *testing.T) {
	t.Helper()
	t.Setenv("HOARDDB_ROOT_PASSWORD", startRootPassword)
	cfg := loadStartConfigKeepingPassword(t)
	seeded, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("prepare (first start): %v", err)
	}
	if err := seeded.Stop(); err != nil {
		t.Fatalf("stop seeding server: %v", err)
	}
}

// BUG-1010: a restart of a node that already has its users ignores the root
// password setting, so a placeholder in it must not stop the start, whichever
// way the setting is supplied. The stored credential stays the one that works.
func TestAPlaceholderRootPasswordOnARestartIsNotRefused(t *testing.T) {
	const placeholder = "<choose one>"
	t.Run("from HOARDDB_ROOT_PASSWORD", func(t *testing.T) {
		seedThenStop(t)
		t.Setenv("HOARDDB_ROOT_PASSWORD", placeholder)
		again := reloadConfig(t)
		again.Server.RootPassword = placeholder
		restarted, err := prepare(again, discardSlog(), io.Discard, noTerminal())
		if err != nil {
			t.Fatalf("prepare refused a restart because the unused setting is a placeholder: %v", err)
		}
		defer func() {
			if err := restarted.Stop(); err != nil {
				t.Errorf("stop restarted server: %v", err)
			}
		}()
		if ok, err := restarted.Auth().VerifyUser(again.Server.RootUser, startRootPassword); err != nil || !ok {
			t.Fatalf("the stored root record no longer authenticates: ok=%v err=%v", ok, err)
		}
	})

	t.Run("from HOARDDB_ROOT_PASSWORD_FILE", func(t *testing.T) {
		seedThenStop(t)
		secret := filepath.Join(t.TempDir(), "root_password")
		if err := os.WriteFile(secret, []byte(placeholder+"\n"), 0o600); err != nil {
			t.Fatalf("write the secret file: %v", err)
		}
		t.Setenv("HOARDDB_ROOT_PASSWORD_FILE", secret)
		again := reloadConfig(t)
		again.Server.RootPassword = placeholder
		restarted, err := prepare(again, discardSlog(), io.Discard, noTerminal())
		if err != nil {
			t.Fatalf("prepare refused a restart because the unused secret file holds a placeholder: %v", err)
		}
		defer func() {
			if err := restarted.Stop(); err != nil {
				t.Errorf("stop restarted server: %v", err)
			}
		}()
		if ok, err := restarted.Auth().VerifyUser(again.Server.RootUser, startRootPassword); err != nil || !ok {
			t.Fatalf("the stored root record no longer authenticates: ok=%v err=%v", ok, err)
		}
	})

	t.Run("with auth_bootstrap_root off", func(t *testing.T) {
		cfg := loadStartConfig(t)
		cfg.Auth.AuthBootstrapRoot = false
		cfg.Server.RootPassword = placeholder
		choice, err := chooseRootPassword(cfg, "admin", noTerminal())
		if err != nil {
			t.Fatalf("a placeholder in a setting that auth_bootstrap_root off ignores refused the start: %v", err)
		}
		if choice.source != rootFromSetting {
			t.Errorf("source = %v, want the setting (so the unused-setting path runs)", choice.source)
		}
	})

	t.Run("a cluster joiner", func(t *testing.T) {
		cfg := clusterStartConfig(t, "node-b", "node-a@127.0.0.1:4400")
		cfg.Server.RootPassword = placeholder
		if _, err := chooseRootPassword(cfg, "admin", noTerminal()); err != nil {
			t.Fatalf("a joiner was refused for a root password setting it ignores: %v", err)
		}
	})

	t.Run("a cluster witness", func(t *testing.T) {
		cfg := clusterStartConfig(t, "node-w")
		cfg.Cluster.Witness = true
		cfg.Server.RootPassword = placeholder
		if _, err := chooseRootPassword(cfg, "admin", noTerminal()); err != nil {
			t.Fatalf("a witness was refused for a root password setting it ignores: %v", err)
		}
	})
}

// BUG-1010: the node that starts a new cluster does use the setting, so a
// placeholder there is still refused, before anything is written.
func TestAPlaceholderRootPasswordOnTheFirstNodeOfANewClusterIsRefused(t *testing.T) {
	cfg := clusterStartConfig(t, "node-a")
	cfg.Server.RootPassword = "<choose one>"
	_, err := chooseRootPassword(cfg, "admin", noTerminal())
	if err == nil || !strings.Contains(err.Error(), "placeholder") {
		t.Fatalf("the first node of a new cluster accepted a placeholder root password: %v", err)
	}
}
