package server

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"

	"golang.org/x/crypto/hkdf"
)

// Pepper HKDF parameters. These two strings are frozen once a credential has
// been stored: changing either re-derives every pepper and stops every stored
// password verifying (spec 6.2.1).
const (
	pepperHKDFSalt = "hoarddb-auth-pepper-v1"
	pepperInfoBase = "auth-pepper-v1:"
	pepperLen      = 32
)

// PepperKey is one generation of the key a node derives its password pepper from.
// ID is the pepper_kid a stored credential names so a reader selects the key by
// ID rather than trying every key.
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
	// path. The path that masks a credential under the current key must pick
	// it without taking keyring.mu: it runs under the AuthManager's lock, and
	// taking keyring.mu there inverts the established lock order (a concurrent
	// VerifyUser holds keyring.mu while pruning and blocks on am.mu for the
	// keyInUse callback). The write path never prunes, so it reads the mirrored
	// current key only.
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

// PepperForKey derives the per-kid password pepper from a pepper key's
// bytes (spec 6.2.1). The key never leaves the process and the derived
// pepper is never persisted: it exists so a stolen credential record is inert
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
