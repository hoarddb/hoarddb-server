package server

import (
	"encoding/base64"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/authscram"
)

// UsersFileName is the file a node without a cluster wrote its user store to.
// No build reads or writes it now that users live in the cluster state; the
// name survives so the start can name a leftover to move out of the data
// directory and the -import-key check can see a sealed one.
const UsersFileName = "users.json"

// maxUsers is the supported ceiling. A single document held in memory on
// every node and rewritten whole per mutation breaks on write amplification
// long before it breaks on the read path, so the boundary is stated and
// refused rather than discovered.
const maxUsers = authrules.MaxUsers

// UsersFilePath returns the location of that legacy user store inside dataDir.
// One name, one place, so no caller invents a different path.
func UsersFilePath(dataDir string) string {
	return filepath.Join(dataDir, UsersFileName)
}

// validateCredentialMaterial judges credential material a client has just
// sent (USER_CREATE, USER_ALTER): the clamp, the salt encoding, two unmasked
// keys of 32 bytes and no mask nonce, which only the node that masks draws.
// The file-level validateWith runs the clamp and validateStoredKeys, because
// a salt defect makes one account unusable and must not stop a server
// booting, saving or applying a push; warnUnusableSalts reports such accounts
// instead.
func validateCredentialMaterial(material CredentialMaterial) error {
	if err := validateCredentialClamp(material); err != nil {
		return err
	}
	if material.MaskNonce != "" {
		return errors.New("the credential carries a mask_nonce, which the node that stores it draws; send the salt and the two keys only")
	}
	if _, _, err := clientKeys(material); err != nil {
		return fmt.Errorf("credential keys: %w; derive the credential again with a current client", err)
	}
	return validateCredentialSalt(material)
}

// validateCredentialSalt refuses a salt that VerifyUser could never decode,
// and one whose decoded length is not the declared salt_len, so salt_len is
// truthful and the 16-byte floor holds for the bytes actually hashed (BUG-0629).
func validateCredentialSalt(material CredentialMaterial) error {
	const saltFix = "credential salt must be standard base64 of salt_len (16+) bytes; the client derives it — check the driver's credential encoding"
	saltBytes, err := base64.StdEncoding.DecodeString(material.Salt)
	if err != nil {
		return fmt.Errorf("%s (got %q: %v)", saltFix, saltPrefix(material.Salt), err)
	}
	if len(saltBytes) != material.Params.SaltLen {
		return fmt.Errorf("%s (the salt decodes to %d bytes but params salt_len is %d)",
			saltFix, len(saltBytes), material.Params.SaltLen)
	}
	return nil
}

// saltPrefix shortens a rejected salt for an error message so a refusal never
// echoes more than a hint of what the client sent.
func saltPrefix(salt string) string {
	const shown = 12
	if len(salt) <= shown {
		return salt
	}
	return salt[:shown] + "..."
}

// validateCredentialClamp enforces the clamp on the work factor. The client
// chooses the work factor, so every field lands on the Argon2 verification path
// and must be inside a window: too low is an account with no work factor, too
// high is a memory bomb planted through the legitimate creation path. The
// window is the client's: a credential outside it is one no client derives, so
// no account can log in with it.
func validateCredentialClamp(material CredentialMaterial) error {
	if material.Algo != CredentialAlgo {
		return fmt.Errorf("credentials algo %q is not supported; the only accepted value is %q", material.Algo, CredentialAlgo)
	}
	if material.Salt == "" {
		return errors.New("credentials salt is empty")
	}
	if material.StoredKey == "" || material.ServerKey == "" {
		return errors.New("credentials stored_key or server_key is empty")
	}
	params := material.Params
	if outside := authscram.WindowViolation(scramParams(params), params.SaltLen); outside != "" {
		return fmt.Errorf("credentials params are outside the window every client derives at: %s; derive the credential again inside it", outside)
	}
	if params.HashLen != defaultArgon2HashLen {
		return fmt.Errorf("credentials params hash_len %d must be %d",
			params.HashLen, defaultArgon2HashLen)
	}
	return nil
}

// defaultArgon2Params is the one work factor every credential is derived at: the constants every
// hoarddb client derives with (ringclient, hoarddb-go), so a server-side derivation and an unknown
// name's challenge have a client-created account's shape.
func defaultArgon2Params() Argon2Params {
	return Argon2Params{
		Memory:      defaultArgon2Memory,
		Iterations:  defaultArgon2Iterations,
		Parallelism: defaultArgon2Parallelism,
		SaltLen:     defaultArgon2SaltLen,
		HashLen:     defaultArgon2HashLen,
	}
}
