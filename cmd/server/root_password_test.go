package main

import (
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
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
// creates no user: on a one-node cluster the length check is armClusterRoot's, so the refusal
// comes after the keystore and the data directory (cluster-always-on spec 7.3, step A3-cmd).
// What must not exist is a user or a ring state, and the text must name the setting and the
// minimum.
func TestAShortRootPasswordStartCreatesNoUser(t *testing.T) {
	const shortPassword = "abcde"
	t.Setenv("HOARDDB_ROOT_PASSWORD", shortPassword)
	cfg := loadStartConfigKeepingPassword(t)

	_, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err == nil {
		t.Fatalf("prepare accepted the %d-character root password from HOARDDB_ROOT_PASSWORD; want a refusal", len(shortPassword))
	}
	for _, want := range []string{"HOARDDB_ROOT_PASSWORD", "12-character minimum"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not say %q", err, want)
		}
	}
	if _, statErr := os.Stat(server.UsersFilePath(cfg.Storage.DataDir)); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the refused start wrote users.json (stat: %v)", statErr)
	}
	if _, statErr := os.Stat(filepath.Join(cfg.Storage.DataDir, "ring")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the refused start wrote cluster state into ring/ (stat: %v)", statErr)
	}
}

// A restart with another root password setting still starts a node that has its administrator, and
// the stored credential is the one that works: the setting seeds only a cluster that has no users
// yet. (A short setting is refused on a one-node cluster by armClusterRoot, which is where the
// length check lives; cluster-always-on spec 7.3, step A3-cmd ported this test off users.json.)
func TestARestartKeepsTheStoredRootCredential(t *testing.T) {
	t.Setenv("HOARDDB_ROOT_PASSWORD", startRootPassword)
	cfg := loadStartConfigKeepingPassword(t)
	seeded, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("prepare (first start): %v", err)
	}
	startedOnceWithRoot(t, seeded, "admin", startRootPassword)

	t.Setenv("HOARDDB_ROOT_PASSWORD", "a-later-setting-1234")
	again := reloadConfig(t)
	again.Server.RootPassword = "a-later-setting-1234"
	restarted, err := prepare(again, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("prepare refused a restart that supplies a second root password: %v", err)
	}
	assertRootAuthenticates(t, restarted, again.Server.RootUser, startRootPassword)
}

// A restart whose root password setting is below the minimum is refused, not silently ignored: on
// a one-node cluster the length check lives in armClusterRoot, which runs after chooseRootPassword
// has taken the setting as this start's root password, so prepare fails and names the setting, the
// value's length and the minimum (BUG-1010, cluster-always-on spec 7.3, step A3-cmd). The stored
// credential is unchanged, so the node still starts and root still logs in with it.
func TestARestartRefusesAShortRootPasswordSetting(t *testing.T) {
	t.Setenv("HOARDDB_ROOT_PASSWORD", startRootPassword)
	cfg := loadStartConfigKeepingPassword(t)
	seeded, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("prepare (first start): %v", err)
	}
	startedOnceWithRoot(t, seeded, "admin", startRootPassword)

	const shortPassword = "abcde"
	t.Setenv("HOARDDB_ROOT_PASSWORD", shortPassword)
	again := reloadConfig(t)
	again.Server.RootPassword = shortPassword
	restarted, err := prepare(again, discardSlog(), io.Discard, noTerminal())
	if err == nil {
		_ = restarted.Stop()
		t.Fatal("prepare accepted a restart whose root password setting is below the minimum; want a refusal")
	}
	for _, want := range []string{"HOARDDB_ROOT_PASSWORD", "5 characters", "12-character minimum"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not say %q", err, want)
		}
	}
	// The stored credential is unchanged: the refusal names the setting, not the node's users, and
	// the first start's credential is still the one the cluster holds. The refused start leaves its
	// store open until the process exits, as a refused process does, so it is read no further here.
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
	assertRootAuthenticates(t, srv, "admin", password)
}

// seedThenStop starts a server on cfg's data directory with startRootPassword,
// so the directory holds the cluster's root administrator, and stops it.
func seedThenStop(t *testing.T) {
	t.Helper()
	t.Setenv("HOARDDB_ROOT_PASSWORD", startRootPassword)
	cfg := loadStartConfigKeepingPassword(t)
	seeded, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("prepare (first start): %v", err)
	}
	startedOnceWithRoot(t, seeded, "admin", startRootPassword)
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
		assertRootAuthenticates(t, restarted, again.Server.RootUser, startRootPassword)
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
		assertRootAuthenticates(t, restarted, again.Server.RootUser, startRootPassword)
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
