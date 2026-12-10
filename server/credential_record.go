package server

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster"
)

// CredentialAlgo is the algorithm of every stored credential and of the material a client sends:
// SCRAM with Argon2id as the derivation.
const CredentialAlgo = cluster.UserAlgo

// credentialMasker is the pepper of one store: the mask of one key field of one credential. A
// one-voter node's is pepperMasker over the keyring's pepper; a member's is clusterpepper.Key.Mask.
type credentialMasker func(label string, maskNonce [authscram.MaskNonceLen]byte, salt []byte) ([authscram.KeyLen]byte, error)

// pepperMasker is the masker of a one-voter node: authscram.Mask under the pepper PepperForKey
// gives for the kid a record names.
func pepperMasker(pepper []byte) credentialMasker {
	return func(label string, maskNonce [authscram.MaskNonceLen]byte, salt []byte) ([authscram.KeyLen]byte, error) {
		return authscram.Mask(pepper, label, maskNonce, salt)
	}
}

// maskedKeys is the stored form of one credential's keys: the nonce this node drew and the two
// keys XORed with their masks over it.
type maskedKeys struct {
	maskNonce            [authscram.MaskNonceLen]byte
	storedKey, serverKey [authscram.KeyLen]byte
}

// maskKeys draws a fresh mask nonce and masks keys under mask. The nonce is drawn here, by the
// node that masks, never taken from a client, so no two credentials share a mask whatever salts
// clients send.
func maskKeys(mask credentialMasker, salt []byte, keys authscram.Keys) (maskedKeys, error) {
	nonce, err := authscram.NewMaskNonce()
	if err != nil {
		return maskedKeys{}, fmt.Errorf("masking a credential: %w", err)
	}
	stored, err := applyMask(mask, authscram.LabelStoredKey, nonce, salt, keys.StoredKey)
	if err != nil {
		return maskedKeys{}, err
	}
	server, err := applyMask(mask, authscram.LabelServerKey, nonce, salt, keys.ServerKey)
	if err != nil {
		return maskedKeys{}, err
	}
	return maskedKeys{maskNonce: nonce, storedKey: stored, serverKey: server}, nil
}

// applyMask is key XOR the mask under label; XOR is its own inverse, so it masks and unmasks.
func applyMask(mask credentialMasker, label string, nonce [authscram.MaskNonceLen]byte, salt []byte, key [authscram.KeyLen]byte) ([authscram.KeyLen]byte, error) {
	pad, err := mask(label, nonce, salt)
	if err != nil {
		return key, fmt.Errorf("masking a credential's %s: %w", label, err)
	}
	for i := range key {
		key[i] ^= pad[i]
	}
	return key, nil
}

// storedMaterial is the stored form of a credential masked under the pepper key the kid names.
func storedMaterial(mask credentialMasker, kid string, salt []byte, params Argon2Params, keys authscram.Keys) (CredentialMaterial, error) {
	masked, err := maskKeys(mask, salt, keys)
	if err != nil {
		return CredentialMaterial{}, err
	}
	params.SaltLen, params.HashLen = len(salt), authscram.KeyLen
	return CredentialMaterial{
		Algo:      CredentialAlgo,
		Salt:      base64.StdEncoding.EncodeToString(salt),
		MaskNonce: base64.StdEncoding.EncodeToString(masked.maskNonce[:]),
		StoredKey: base64.StdEncoding.EncodeToString(masked.storedKey[:]),
		ServerKey: base64.StdEncoding.EncodeToString(masked.serverKey[:]),
		Params:    params,
		PepperKID: kid,
	}, nil
}

// clientKeys decodes the salt and the unmasked keys of client-sent material that
// validateCredentialMaterial has passed.
func clientKeys(material CredentialMaterial) ([]byte, authscram.Keys, error) {
	salt, err := base64.StdEncoding.DecodeString(material.Salt)
	if err != nil {
		return nil, authscram.Keys{}, fmt.Errorf("the salt must be standard base64: %w", err)
	}
	var keys authscram.Keys
	if err := decodeKey(material.StoredKey, "stored_key", &keys.StoredKey); err != nil {
		return nil, authscram.Keys{}, err
	}
	if err := decodeKey(material.ServerKey, "server_key", &keys.ServerKey); err != nil {
		return nil, authscram.Keys{}, err
	}
	return salt, keys, nil
}

// decodeKey decodes one base64 key field of exactly authscram.KeyLen bytes into dst.
func decodeKey(text, field string, dst *[authscram.KeyLen]byte) error {
	raw, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		return fmt.Errorf("the %s must be standard base64: %w", field, err)
	}
	if len(raw) != authscram.KeyLen {
		return fmt.Errorf("the %s decodes to %d bytes, and a key is %d", field, len(raw), authscram.KeyLen)
	}
	copy(dst[:], raw)
	clear(raw)
	return nil
}

// maskClientMaterial is a client's credential as a one-voter node stores it: masked under the
// current key's pepper with a nonce this node draws, on create and on alter.
func maskClientMaterial(material CredentialMaterial, pepper []byte, kid string) (CredentialMaterial, error) {
	salt, keys, err := clientKeys(material)
	if err != nil {
		return CredentialMaterial{}, err
	}
	return storedMaterial(pepperMasker(pepper), kid, salt, material.Params, keys)
}

// unmaskedStoredKey is a stored credential's StoredKey under mask: what the S1b password login
// compares a server-side derivation with until S2a replaces that login.
func unmaskedStoredKey(mask credentialMasker, material CredentialMaterial) ([authscram.KeyLen]byte, error) {
	stored, server, err := unmaskedKeys(mask, material)
	clear(server[:])
	return stored, err
}

// unmaskedKeys is a stored credential's StoredKey and ServerKey, unmasked under mask: two HMACs of
// the pepper, as a login proof costs the server.
func unmaskedKeys(mask credentialMasker, material CredentialMaterial) (stored, server [authscram.KeyLen]byte, err error) {
	salt, err := base64.StdEncoding.DecodeString(material.Salt)
	if err != nil {
		return stored, server, fmt.Errorf("decode salt: %w", err)
	}
	nonceBytes, err := base64.StdEncoding.DecodeString(material.MaskNonce)
	if err != nil || len(nonceBytes) != authscram.MaskNonceLen {
		return stored, server, fmt.Errorf("decode mask nonce: want %d bytes of base64", authscram.MaskNonceLen)
	}
	var nonce [authscram.MaskNonceLen]byte
	copy(nonce[:], nonceBytes)
	if err := decodeKey(material.StoredKey, "stored_key", &stored); err != nil {
		return stored, server, err
	}
	if stored, err = applyMask(mask, authscram.LabelStoredKey, nonce, salt, stored); err != nil {
		return stored, server, err
	}
	if err := decodeKey(material.ServerKey, "server_key", &server); err != nil {
		return stored, server, err
	}
	server, err = applyMask(mask, authscram.LabelServerKey, nonce, salt, server)
	return stored, server, err
}

// passwordMatches derives the password at the record's salt and work factor and reports, in
// constant time, whether it gives the record's StoredKey. It is the server-side check the old
// OpAuth password login keeps until the exchange replaces it.
func passwordMatches(mask credentialMasker, material CredentialMaterial, password string) (bool, error) {
	stored, err := unmaskedStoredKey(mask, material)
	if err != nil {
		return false, err
	}
	salt, err := base64.StdEncoding.DecodeString(material.Salt)
	if err != nil {
		return false, fmt.Errorf("decode salt: %w", err)
	}
	keys, err := authscram.Derive([]byte(password), salt, scramParams(material.Params))
	if err != nil {
		return false, fmt.Errorf("derive the password: %w", err)
	}
	defer clearKeys(&keys)
	return subtle.ConstantTimeCompare(keys.StoredKey[:], stored[:]) == 1, nil
}

// scramParams is the authscram form of a work factor.
func scramParams(p Argon2Params) authscram.Params {
	return authscram.Params{Iterations: p.Iterations, MemoryKiB: p.Memory, Parallelism: p.Parallelism}
}

// clearKeys zeroes a derivation's keys once they are no longer needed.
func clearKeys(keys *authscram.Keys) {
	clear(keys.ClientKey[:])
	clear(keys.StoredKey[:])
	clear(keys.ServerKey[:])
}

// deriveServerSide is a server-side derivation from a plaintext the node already holds (root
// seeding, SetPassword, the offline reset): a fresh salt of params.SaltLen bytes and the keys.
// authscram refuses a work factor or salt length outside the client window, so a node never writes
// a credential no client can log in to (M28).
func deriveServerSide(password string, params Argon2Params) ([]byte, authscram.Keys, error) {
	salt := make([]byte, params.SaltLen)
	if _, err := rand.Read(salt); err != nil {
		return nil, authscram.Keys{}, fmt.Errorf("generate salt: %w", err)
	}
	keys, err := authscram.Derive([]byte(password), salt, scramParams(params))
	if err != nil {
		return nil, authscram.Keys{}, fmt.Errorf("derive the credential: %w", err)
	}
	return salt, keys, nil
}

// errDerivationBusy is the refusal of a server-side derivation that found every derivation slot
// held for the gate's whole timeout.
var errDerivationBusy = errors.New("every password-hashing slot stayed busy with logins; nothing was written. Wait for the login load to fall and run it again, or raise HOARDDB_AUTH_MAX_DERIVATIONS")
