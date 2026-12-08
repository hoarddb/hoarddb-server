package server

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"golang.org/x/crypto/hkdf"
)

// authKeyFile is the one-voter node's pepper root: 32 random bytes, 0600, read at
// startup. A missing file is a first start, a corrupt one is a startup error (spec 11).
// The name predates the removal of login tokens and is kept so a data directory keeps opening.
const (
	authKeyFile = "auth.token.key"

	// rootPasswordFile is where older versions kept the
	// generated root password in plain text. It is never written now: a start
	// that finds one converts it (the hash goes to users.json) and deletes it.
	rootPasswordFile = "root.password"
)

// authKeyLen is the length of the key file's contents.
const authKeyLen = 32

// Pepper HKDF parameters. These two strings are frozen once a users.json has
// shipped: changing either re-derives every pepper and stops every stored
// password verifying (spec 6.2.1).
const (
	pepperHKDFSalt = "hoarddb-auth-pepper-v1"
	pepperInfoBase = "auth-pepper-v1:"
	pepperLen      = 32
)

// PepperKey is one generation of the key a one-voter node derives its password pepper from
// and seals users.json under. ID is the pepper_kid a stored credential names so a reader
// selects the key by ID rather than trying every key.
type PepperKey struct {
	ID    string
	Bytes []byte
}

// newPepperKey derives the kid (8 hex chars of sha256(key)) and wraps the
// key material. The bytes are never logged.
func newPepperKey(keyBytes []byte) PepperKey {
	sum := sha256.Sum256(keyBytes)
	return PepperKey{
		ID:    hex.EncodeToString(sum[:])[:8],
		Bytes: keyBytes,
	}
}

// Keyring holds the current pepper key and any older one a stored credential still
// names. Every stored password is written under the current key; a reader selects by the
// credential's kid, and there is no try-every-key fallback (spec 3.4 requirement 6).
//
// Pruning is lazy: Current and KeyByID drop a previous key no credential names on
// read, so there is no ticker and no goroutine. The mutex is required because
// pruning mutates the ring while concurrent readers use it.
//
// A key named by a stored credential survives pruning however old it is:
// dropping it is a user who can never authenticate again (spec 6.2.1). keyInUse reports
// how many credentials name a kid; a nil callback is treated as "unknown", which keeps
// every key rather than guessing a key is unused.
type Keyring struct {
	mu       sync.Mutex
	entries  []PepperKey
	keyInUse func(kid string) int
	logger   *slog.Logger

	// current mirrors entries[last] as a lock-free snapshot for the write
	// path. usersConfig.Save must pick the encryption key without taking
	// keyring.mu: it runs under the AuthManager's lock, and taking keyring.mu
	// there inverts the established lock order (a concurrent VerifyUser holds
	// keyring.mu while pruning and blocks on am.mu for the keyInUse callback).
	// The write path never prunes, so it reads the mirrored current key only.
	current atomic.Value // PepperKey
}

// currentKeyLocked mirrors the newest key for Save. Caller holds k.mu.
func (k *Keyring) currentKeyLocked() {
	if len(k.entries) == 0 {
		return
	}
	k.current.Store(k.entries[len(k.entries)-1])
}

// SetKeyInUse installs the callback pruneLocked consults before dropping a
// key. It must not call back into the keyring (no keyring methods), or the
// lock re-enters.
func (k *Keyring) SetKeyInUse(fn func(kid string) int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.keyInUse = fn
}

// Current returns the key new credentials are masked under, after dropping any
// previous key no credential names. The last entry is never pruned.
func (k *Keyring) Current() PepperKey {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.pruneLocked()
	if len(k.entries) == 0 {
		return PepperKey{}
	}
	return k.entries[len(k.entries)-1]
}

// currentNoPrune returns the key Save encrypts a users file under: the same
// key Current returns — the last entry is never pruned — read without the
// keyring mutex. Save runs under am.mu on the persistence and push-accept
// paths, and taking keyring.mu there would invert the lock order against a
// concurrent prune (which calls back into am.mu via the keyInUse callback).
// The mirrored snapshot is maintained by add and BuildKeyring.
func (k *Keyring) currentNoPrune() PepperKey {
	if v := k.current.Load(); v != nil {
		return v.(PepperKey)
	}
	return PepperKey{}
}

// KeyByID returns the key with the given `kid`. An unknown kid is a miss;
// it never falls back to trying every key.
func (k *Keyring) KeyByID(id string) (PepperKey, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.pruneLocked()
	for i := len(k.entries) - 1; i >= 0; i-- {
		if k.entries[i].ID == id {
			return k.entries[i], true
		}
	}
	return PepperKey{}, false
}

// add installs a new current key, then prunes. The ring additionally keeps any
// older key a stored credential still names, so a rotation can never lock a
// user out (spec 6.2.1).
func (k *Keyring) add(key PepperKey) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.entries = append(k.entries, key)
	k.currentKeyLocked()
	retained := k.pruneLocked()
	if retained > 0 && k.logger != nil {
		k.logger.Warn("pepper keys kept because stored passwords still reference them",
			"referenced_keys", retained,
			"fix", "have those users change their passwords, or keep the previous key material")
	}
}

// pruneLocked drops previous keys that no stored credential references. It returns the
// number of keys retained only because a credential references them. Caller holds k.mu.
//
// A nil keyInUse is "unknown": every key is retained, because a pruned
// pepper is a user who can never authenticate again, and guessing the other
// way is irreversible.
func (k *Keyring) pruneLocked() int {
	if len(k.entries) <= 1 {
		return 0
	}
	current := k.entries[len(k.entries)-1]
	previous := k.entries[:len(k.entries)-1]
	survivors := make([]PepperKey, 0, len(k.entries))
	referenced := 0
	for _, entry := range previous {
		count := -1
		if k.keyInUse != nil {
			count = k.keyInUse(entry.ID)
		}
		if count != 0 { // -1 (unknown) or >0 both mean "keep"
			survivors = append(survivors, entry)
			if count > 0 {
				referenced++
			}
		}
	}
	k.entries = append(survivors, current)
	return referenced
}

// LoadOrCreateAuthKey returns the one-voter node's pepper key from
// {dataDir}/auth.token.key, on a node that does not seal its credential files.
func LoadOrCreateAuthKey(dataDir string) ([]byte, error) {
	return CredentialKeys{}.loadOrCreateAuthKey(dataDir)
}

// loadOrCreateAuthKey returns the one-voter node's pepper key from
// {dataDir}/auth.token.key, opening it under the node master when it is
// sealed. A missing file is a first start and is created with 32 random
// bytes at 0600, sealed when k seals the node's credentials. An existing file
// that does not hold exactly 32 bytes is corrupt, and one that does not open
// is refused: silently regenerating either would leave every stored password
// unverifiable while looking like a normal boot.
func (k CredentialKeys) loadOrCreateAuthKey(dataDir string) ([]byte, error) {
	path := authKeyCredential.path(dataDir)
	key, _, err := k.readCredential(dataDir, authKeyCredential)
	if err == nil {
		if len(key) != authKeyLen {
			return nil, fmt.Errorf("password pepper key %s is corrupt: got %d bytes, want %d. Restore it from backup. If it is lost for good, every stored password is lost with it: move it and users.json aside, start the node with HOARDDB_ROOT_PASSWORD set, and create the other accounts again", path, len(key), authKeyLen)
		}
		return key, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("read password pepper key: %w", err)
	}

	key = make([]byte, authKeyLen)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate password pepper key: %w", err)
	}
	if err := k.writeCredential(dataDir, authKeyCredential, key); err != nil {
		return nil, fmt.Errorf("write password pepper key: %w", err)
	}
	return key, nil
}

// RootPasswordFilePath is the plaintext root password file an older version
// left in dataDir. Only the upgrade conversion and -reset-password look at it.
func RootPasswordFilePath(dataDir string) string {
	return filepath.Join(dataDir, rootPasswordFile)
}

// ReadLegacyRootPassword returns the root password an older version saved to
// {dataDir}/root.password, so an upgrade can seed or keep it as a hash before
// the file is deleted. found is false when there is no file. An empty file is
// an error rather than a silent new credential: it only exists when the old
// write was interrupted, and it holds nothing to convert.
func ReadLegacyRootPassword(dataDir string) (password string, found bool, err error) {
	path := RootPasswordFilePath(dataDir)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("read root password file %s: %w", path, err)
	}
	password = strings.TrimSpace(string(data))
	if password == "" {
		return "", false, fmt.Errorf("root password file %s is empty, which happens only when its write was interrupted; it holds no usable credential. Set HOARDDB_ROOT_PASSWORD and restart to provide the root password directly, bypassing this file", path)
	}
	return password, true, nil
}

// RetireRootPasswordFile removes the root.password an older version left in
// dataDir once users.json holds the root credential: the plaintext must not
// outlive the conversion to a hash. A missing file is not an error: most
// nodes never had one, or have none left to retire.
//
// It runs at startup before the listeners open, or from -reset-password
// after CheckServerStopped, so nothing reads the file concurrently.
func RetireRootPasswordFile(dataDir string) error {
	path := RootPasswordFilePath(dataDir)
	if err := os.Remove(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("remove root password file %s: %w", path, err)
	}
	return nil
}

// PepperForKey derives the per-kid password pepper from a pepper key's
// bytes (spec 6.2.1). The key never leaves the process and the derived
// pepper is never persisted: it exists so a stolen users.json is inert
// without the key material. The parameters are frozen once records exist.
func PepperForKey(key PepperKey, deploymentID string) []byte {
	reader := hkdf.New(sha256.New, key.Bytes,
		[]byte(pepperHKDFSalt), []byte(pepperInfoBase+deploymentID))
	pepper := make([]byte, pepperLen)
	// hkdf.Reader over SHA-256 cannot fail for 32 bytes; there is no
	// recoverable error to propagate.
	_, _ = io.ReadFull(reader, pepper)
	return pepper
}

// BuildKeyring builds the pepper keyring of a one-voter node from {dataDir}/auth.token.key,
// creating the file on a first start.
func BuildKeyring(dataDir string, logger *slog.Logger) (*Keyring, error) {
	return buildKeyring(keyringRequest{dataDir: dataDir, logger: logger})
}

// keyringRequest is what buildKeyring builds the pepper keyring from.
type keyringRequest struct {
	dataDir string
	// credentials reads and creates auth.token.key, sealed when the node
	// seals its credential files.
	credentials CredentialKeys
	logger      *slog.Logger
}

// buildKeyring is BuildKeyring for a node whose credential files may be
// sealed.
func buildKeyring(req keyringRequest) (*Keyring, error) {
	keyPath := filepath.Join(req.dataDir, authKeyFile)
	keyBytes, err := req.credentials.loadOrCreateAuthKey(req.dataDir)
	if err != nil {
		return nil, err
	}
	if len(keyBytes) == 0 {
		return nil, fmt.Errorf("password pepper key %s is empty", keyPath)
	}
	key := newPepperKey(keyBytes)
	req.logger.Info("password pepper key ready", "kid", key.ID, "source", "loaded from "+keyPath)
	keyring := &Keyring{entries: []PepperKey{key}, logger: req.logger}
	keyring.currentKeyLocked()
	return keyring, nil
}
