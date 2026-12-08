package server

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadOrCreateAuthKeyCreates0600AndReuses(t *testing.T) {
	dir := t.TempDir()

	first, err := LoadOrCreateAuthKey(dir)
	if err != nil {
		t.Fatalf("first LoadOrCreateAuthKey: %v", err)
	}
	if len(first) != authKeyLen {
		t.Fatalf("generated key length = %d, want %d", len(first), authKeyLen)
	}

	path := filepath.Join(dir, authKeyFile)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat key file: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("key file permissions = %o, want 600", perm)
	}

	second, err := LoadOrCreateAuthKey(dir)
	if err != nil {
		t.Fatalf("second LoadOrCreateAuthKey: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("second load returned a different key; the file must be reused, not regenerated")
	}
}

func TestLoadOrCreateAuthKeyTruncatedIsError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, authKeyFile)
	if err := os.WriteFile(path, []byte("too short"), 0600); err != nil {
		t.Fatalf("write truncated key: %v", err)
	}

	_, err := LoadOrCreateAuthKey(dir)
	if err == nil {
		t.Fatal("truncated key file must fail the start, not regenerate")
	}
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("error %q does not name the corrupt path %q", err, path)
	}
}

// TestBuildKeyringReadsTheKeyFileAndCreatesItOnce: the pepper key is the contents of auth.token.key,
// created with 32 random bytes on a first start and read back unchanged on the next, so stored
// passwords keep verifying across restarts. Nothing else seeds it: the cluster token and the
// deployment id play no part in which key a node holds.
func TestBuildKeyringReadsTheKeyFileAndCreatesItOnce(t *testing.T) {
	dir := t.TempDir()
	first, err := BuildKeyring(dir, discardLogger())
	if err != nil {
		t.Fatalf("BuildKeyring on a first start: %v", err)
	}
	onDisk, err := LoadOrCreateAuthKey(dir)
	if err != nil {
		t.Fatalf("read the key file: %v", err)
	}
	if !bytes.Equal(first.Current().Bytes, onDisk) {
		t.Fatal("the keyring's key is not the contents of auth.token.key")
	}
	second, err := BuildKeyring(dir, discardLogger())
	if err != nil {
		t.Fatalf("BuildKeyring on a restart: %v", err)
	}
	if first.Current().ID != second.Current().ID {
		t.Fatalf("a restart changed the pepper key from %s to %s, so every stored password would stop verifying", first.Current().ID, second.Current().ID)
	}
}

// TestKeyringDropsAnUnreferencedPreviousKeyAtOnce: the overlap window only served token key
// rotation, so a superseded key no stored credential names is gone on
// the next read, and an unknown kid misses with no try-every-key fallback.
func TestKeyringDropsAnUnreferencedPreviousKeyAtOnce(t *testing.T) {
	previous := newPepperKey([]byte("previous-key-material-32-bytes!"))
	current := newPepperKey([]byte("current-key-material-32-bytes!!"))
	ring := &Keyring{
		entries:  []PepperKey{previous, current},
		keyInUse: func(string) int { return 0 },
	}

	if _, ok := ring.KeyByID("deadbeef"); ok {
		t.Fatal("unknown kid must miss; there is no try-every-key fallback")
	}
	if got := ring.Current(); got.ID != current.ID {
		t.Fatalf("Current() = %s, want the newest key %s", got.ID, current.ID)
	}
	if _, ok := ring.KeyByID(previous.ID); ok {
		t.Fatal("an unreferenced superseded key must be dropped at once")
	}
	if _, ok := ring.KeyByID(current.ID); !ok {
		t.Fatal("current kid must survive pruning")
	}
}

func TestKeyringHoldsOnlyTheCurrentKeyWhenNothingNamesAnother(t *testing.T) {
	ring := &Keyring{keyInUse: func(string) int { return 0 }}
	for i := 0; i < 4; i++ {
		ring.add(newPepperKey([]byte{byte(i) + 1, 2, 3, 4}))
	}
	if got := len(ring.entries); got != 1 {
		t.Fatalf("keyring holds %d keys, want only the current one", got)
	}
}

// TestKeyringPruneRefusesAReferencedKid is the invariant that, if wrong,
// locks users out permanently: a stored credential names a kid, the key
// is superseded, and the prune must keep it anyway (spec 6.2.1).
func TestKeyringPruneRefusesAReferencedKid(t *testing.T) {
	referenced := newPepperKey([]byte("referenced-key-material-32-bytes"))
	unreferenced := newPepperKey([]byte("unreferenced-key-material-32-by"))
	current := newPepperKey([]byte("current-key-material-32-bytes!!!"))
	ring := &Keyring{
		entries:  []PepperKey{referenced, unreferenced, current},
		keyInUse: func(kid string) int { return 0 },
	}
	ring.keyInUse = func(kid string) int {
		if kid == referenced.ID {
			return 3
		}
		return 0
	}

	// A read path prunes lazily; the referenced key must survive and the
	// unreferenced one must go.
	if _, ok := ring.KeyByID(current.ID); !ok {
		t.Fatal("current kid must validate")
	}
	if _, ok := ring.KeyByID(referenced.ID); !ok {
		t.Fatal("a kid a stored credential names must never be pruned")
	}
	if _, ok := ring.KeyByID(unreferenced.ID); ok {
		t.Fatal("an unreferenced superseded kid must be pruned")
	}
}

// TestKeyringPruneRefusesWithNilStore proves a missing user store fails safe:
// the keyring cannot prove a kid is unreferenced, so it keeps it rather than
// guessing (spec 6.2.1, build-doc trap 4).
func TestKeyringPruneRefusesWithNilStore(t *testing.T) {
	previous := newPepperKey([]byte("previous-key-material-32-bytes!"))
	current := newPepperKey([]byte("current-key-material-32-bytes!!"))
	ring := &Keyring{entries: []PepperKey{previous, current}}
	if _, ok := ring.KeyByID(previous.ID); !ok {
		t.Fatal("with no user store, pruning must not drop a possibly-referenced key")
	}
}

// TestReadLegacyRootPassword: the upgrade reads an older version's file,
// trimmed, and a missing file is "not found", not an error.
func TestReadLegacyRootPassword(t *testing.T) {
	dir := t.TempDir()
	if _, found, err := ReadLegacyRootPassword(dir); found || err != nil {
		t.Fatalf("no file: found=%v err=%v, want not found and no error", found, err)
	}
	if err := os.WriteFile(RootPasswordFilePath(dir), []byte("older-secret\n"), 0600); err != nil {
		t.Fatalf("write root.password: %v", err)
	}
	password, found, err := ReadLegacyRootPassword(dir)
	if err != nil || !found || password != "older-secret" {
		t.Fatalf("ReadLegacyRootPassword = %q, %v, %v; want the trimmed contents", password, found, err)
	}
}

// TestReadLegacyRootPasswordEmptyErrorNamesTheFix: an empty file is a corrupt
// first-run artifact (an older version's write was interrupted), not a
// credential to convert; the error says so and points at a real product
// action rather than a bare "delete it".
func TestReadLegacyRootPasswordEmptyErrorNamesTheFix(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(RootPasswordFilePath(dir), []byte("\n"), 0600); err != nil {
		t.Fatalf("write empty root password: %v", err)
	}
	_, _, err := ReadLegacyRootPassword(dir)
	if err == nil {
		t.Fatal("an empty root password file must fail, not silently start without a root credential")
	}
	if strings.Contains(err.Error(), "delete") {
		t.Fatalf("error %q tells the operator to delete the file", err)
	}
	if !strings.Contains(err.Error(), "HOARDDB_ROOT_PASSWORD") {
		t.Fatalf("error %q does not name a real product action for the corrupt file", err)
	}
}
