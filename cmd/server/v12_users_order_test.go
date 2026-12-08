package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// The FORMAT marker hoardDB 1.2 wrote: format 14 is the ring format of state level 6
// (cluster/wire:ringFormatOfLevel, v12Level). A directory naming it is the one 1.3 refuses with
// RingFormatV12Refusal.
const v12RingFormatLine = "hoarddb ring format 14\n"

// v12UsersFile is a users.json of format 1, the layout hoardDB before 1.3 wrote: a peppered
// Argon2id hash that no challenge-response login can check.
const v12UsersFile = `{"format_version":1,"term":1,"version":1,"master":"node-a","users":[{"user":"root","roles":[{"role":"root","db":"*"}],` +
	`"credentials":{"algo":"argon2id","salt":"AAAAAAAAAAAAAAAAAAAAAA==","hash":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",` +
	`"params":{"memory":65536,"iterations":3,"parallelism":4,"salt_len":16,"hash_len":32},"pepper_kid":"k"},"enabled":true,"epoch":0}]}`

// TestAFormat1UsersFileBesideAV12RingIsRefusedForTheRing (BUG-1056, acceptance 1): a data
// directory holding both files a hoardDB 1.2 directory has — a format-1 users.json and a FORMAT
// marker of 14 — is refused for the ring, with the text OpenNode gives and the ring refusal's exit
// status, before the users file is read. The users-file text tells the operator to move
// users.json aside and start again, which the next start refuses for the ring: advice that cannot
// work, and the real answer only on a second failed start. Read-only either way: every
// file keeps its mode, size, modification time and content.
func TestAFormat1UsersFileBesideAV12RingIsRefusedForTheRing(t *testing.T) {
	cfg := loadStartConfigWithRoot(t)
	ringDir := filepath.Join(cfg.Storage.DataDir, "ring")
	if err := os.MkdirAll(ringDir, 0o700); err != nil {
		t.Fatalf("creating the ring directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ringDir, "FORMAT"), []byte(v12RingFormatLine), 0o600); err != nil {
		t.Fatalf("writing the ring format marker: %v", err)
	}
	usersPath := filepath.Join(cfg.Storage.DataDir, "users.json")
	if err := os.WriteFile(usersPath, []byte(v12UsersFile), 0o600); err != nil {
		t.Fatalf("writing the format-1 users file: %v", err)
	}
	before := dataDirFacts(t, cfg.Storage.DataDir)

	srv, err := prepare(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), io.Discard, noTerminal())
	if err == nil {
		if stopErr := srv.Stop(); stopErr != nil {
			t.Errorf("stopping the start that should have been refused: %v", stopErr)
		}
		t.Fatal("prepare accepted a v1.2 ring directory beside a format-1 users.json")
	}
	var refusal *wire.RingFormatV12Refusal
	if !errors.As(err, &refusal) {
		t.Fatalf("prepare = %v, want the ring's *wire.RingFormatV12Refusal, not the users-file refusal", err)
	}
	want := (&wire.RingFormatV12Refusal{Dir: ringDir}).Error()
	if got := err.Error(); got != want {
		t.Errorf("the refusal text\n got %q\nwant %q", got, want)
	}
	if strings.Contains(err.Error(), "users.json at") {
		t.Errorf("the refusal is the users-file one, whose advice the next start cannot follow: %v", err)
	}
	if got := startFailureExitCode(err); got != cluster.DivergedExitCode {
		t.Errorf("the refused start exits %d, want %d, the ring refusal's", got, cluster.DivergedExitCode)
	}
	if after := dataDirFacts(t, cfg.Storage.DataDir); !reflect.DeepEqual(before, after) {
		for path, was := range before {
			if now, ok := after[path]; !ok || now != was {
				t.Errorf("%s changed under the refused start: was %+v, now %+v (present %v)", path, was, now, ok)
			}
		}
		for path := range after {
			if _, ok := before[path]; !ok {
				t.Errorf("%s was created by the refused start", path)
			}
		}
	}
}

// TestAFormat1UsersFileBesideAFreshRingIsStillRefusedByItsFormat (BUG-1056, acceptance 2): the
// ring refusal wins only when the ring directory is the one hoardDB 1.2 wrote. Beside a ring
// directory this build can open, the format-1 users.json is refused with its own text, the move
// aside and the fresh start, and the start exits 1 as before.
func TestAFormat1UsersFileBesideAFreshRingIsStillRefusedByItsFormat(t *testing.T) {
	cfg := loadStartConfigWithRoot(t)
	ringDir := filepath.Join(cfg.Storage.DataDir, "ring")
	if err := os.MkdirAll(ringDir, 0o700); err != nil {
		t.Fatalf("creating the ring directory: %v", err)
	}
	fresh, ok := wire.RingFormatOfLevel(cluster.BuildStateRange().Max)
	if !ok {
		t.Fatalf("this build declares state level %d with no ring format", cluster.BuildStateRange().Max)
	}
	if err := os.WriteFile(filepath.Join(ringDir, "FORMAT"), fmt.Appendf(nil, "hoarddb ring format %d\n", fresh), 0o600); err != nil {
		t.Fatalf("writing the ring format marker: %v", err)
	}
	usersPath := filepath.Join(cfg.Storage.DataDir, "users.json")
	if err := os.WriteFile(usersPath, []byte(v12UsersFile), 0o600); err != nil {
		t.Fatalf("writing the format-1 users file: %v", err)
	}

	srv, err := prepare(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), io.Discard, noTerminal())
	if err == nil {
		if stopErr := srv.Stop(); stopErr != nil {
			t.Errorf("stopping the start that should have been refused: %v", stopErr)
		}
		t.Fatal("prepare accepted a format-1 users.json beside a ring directory this build opens")
	}
	var refusal *wire.RingFormatV12Refusal
	if errors.As(err, &refusal) {
		t.Fatalf("prepare = %v, want the users-file refusal: the ring directory is not from 1.2", err)
	}
	want := "users.json at " + usersPath + " is format 1, written by hoardDB before 1.3"
	if !strings.Contains(err.Error(), want) {
		t.Errorf("prepare = %v\nwant it to contain %q", err, want)
	}
	if got := startFailureExitCode(err); got != 1 {
		t.Errorf("the refused start exits %d, want 1, the users-file refusal's", got)
	}
}
