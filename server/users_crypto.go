package server

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/hoarddb/hoarddb-server/sealed"
)

// usersFileMagic marks an encrypted users file: the first 4 bytes are \x00HDB. Anything else is
// the plain JSON an earlier build wrote.
var usersFileMagic = []byte{0x00, 'H', 'D', 'B'}

// ErrUsersKeyMissing is a users.json sealed under a key the keyring does not
// hold: the old single-node password key is not the one the file was written under.
var ErrUsersKeyMissing = errors.New("users.json is sealed under a key this node does not hold")

// isEncryptedUsersFile reports whether data carries the magic header that
// marks an encrypted users file ("first 4 bytes are \x00HDB", spec §2).
func isEncryptedUsersFile(data []byte) bool {
	return len(data) >= len(usersFileMagic) && bytes.Equal(data[:len(usersFileMagic)], usersFileMagic)
}

// usersFileGen is the envelope generation a save writes over existing (spec
// §2.3): the generation of the sealed file it replaces, plus one, so no two
// saves seal under the same derived key. A predecessor with no generation (no
// file, plaintext JSON, the legacy {0x00, 0x01} envelope) is replaced at 1.
// The header is read before any key is used, so an edited generation can at
// worst make one derived key seal a second message under a fresh nonce, the
// rollback case §2.3 accepts. It never wraps to 0.
func usersFileGen(existing []byte) (uint64, error) {
	if len(existing) < sealed.EnvelopeHeaderLen || !isEncryptedUsersFile(existing) || existing[4] != sealed.Version {
		return 1, nil
	}
	gen := binary.BigEndian.Uint64(existing[14:22])
	if gen == math.MaxUint64 {
		return 0, fmt.Errorf("its envelope generation is %d, the largest a header can hold, so the file was edited; restore it from a backup", gen)
	}
	return gen + 1, nil
}

// sealUsersWithNodeMaster seals plaintext users.json under the node master,
// using the sealed.Seal primitive with purpose 0x01 (users), deriving from
// the node master, and identity "users/" + gen.
func sealUsersWithNodeMaster(plaintext []byte, nodeMaster *NodeMaster, gen uint64) ([]byte, error) {
	if nodeMaster == nil {
		return nil, fmt.Errorf("cannot seal users.json: node master is nil")
	}
	sealed, err := sealed.Seal(sealed.PurposeUsers, nodeMaster.Bytes(), "users", gen, plaintext)
	if err != nil {
		return nil, fmt.Errorf("sealing users.json: %w", err)
	}
	return sealed, nil
}

// openUsersWithNodeMaster opens a users.json sealed under the node master,
// returning the plaintext and the generation that was read from the header.
func openUsersWithNodeMaster(ciphertext []byte, nodeMaster *NodeMaster) ([]byte, uint64, error) {
	if nodeMaster == nil {
		return nil, 0, fmt.Errorf("users.json is sealed under a node master key, but no keystore is configured for this command or start. " +
			"Run it with the encryption settings this data directory was created with: encryption.keystore and its key, and encryption.mode on or require " +
			"(HOARDDB_ENCRYPTION_KEYSTORE, HOARDDB_ENCRYPTION_KEY_FILE, HOARDDB_ENCRYPTION_MODE, or the same configuration file)")
	}
	plaintext, gen, err := sealed.Open(sealed.PurposeUsers, nodeMaster.Bytes(), func(g uint64) string {
		return fmt.Sprintf("users/%d", g)
	}, ciphertext)
	if err != nil {
		return nil, 0, fmt.Errorf("opening sealed users.json: %w", err)
	}
	return plaintext, gen, nil
}
