// Package authscram is the arithmetic of hoardDB's login exchange, scram-argon2id: RFC 5802's
// message grammar and mutual proof with Argon2id as the password derivation. It holds no state,
// reads no clock, file or configuration, and never logs:
// the server, ringclient and the generator of clients/testdata/driver-vectors/scram-argon2id.json
// all call it, and the Go driver reimplements it against that file.
//
// Secrets: the package zeroes the intermediate buffers it owns (SaltedPassword inside Derive,
// ClientSignature, the recovered ClientKey, a mask once applied). It cannot zero the caller's
// password, the arrays it returns by value, or the internal state of Argon2id and HMAC; the caller
// owns those.
package authscram

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"

	"golang.org/x/crypto/argon2"

	"github.com/hoarddb/hoarddb-server/authrules"
)

// KeyLen is the length of every key and proof in the exchange: SHA-256's output.
const KeyLen = 32

// MaskNonceLen is the length of the nonce the masking node draws for each credential (§3.2).
const MaskNonceLen = 16

// The two labels of the pepper mask (§3.2). Neither holds a 0x00 byte, so the PRF input
// label || 0x00 || mask nonce || salt encodes injectively.
const (
	LabelStoredKey = "hoardDB scram-argon2id v1 stored_key"
	LabelServerKey = "hoardDB scram-argon2id v1 server_key"
)

// LabelUnknownUserSalt is the label of the salt an unknown name is challenged with (§4.3). It
// holds no 0x00 byte and differs from both mask labels before their first 0x00, so the PRF's
// inputs for the two uses never meet.
const LabelUnknownUserSalt = "hoardDB unknown-user salt v1"

// The RFC 5802 HMAC labels that split SaltedPassword into the two keys.
const (
	clientKeyLabel = "Client Key"
	serverKeyLabel = "Server Key"
)

// Params is the Argon2id work factor a credential was derived at: passes, memory in KiB and lanes.
type Params struct {
	Iterations  uint32
	MemoryKiB   uint32
	Parallelism uint8
}

// Keys is what one derivation yields: the client keeps ClientKey and ServerKey, the server keeps
// StoredKey and ServerKey (masked).
type Keys struct {
	ClientKey [KeyLen]byte
	StoredKey [KeyLen]byte
	ServerKey [KeyLen]byte
}

// WindowViolation says what in p or a salt of saltLen bytes lies outside the credential window
// (authrules.CredentialWindowViolation), or "" when all of it lies inside. A client refuses a
// challenge outside it, so every deriver, server-side ones included, must stay inside it (§3.5).
func WindowViolation(p Params, saltLen int) string {
	return authrules.CredentialWindowViolation(int64(p.MemoryKiB), int64(p.Iterations), int64(p.Parallelism), saltLen, KeyLen)
}

// SaltedPassword is Argon2id(pw, salt, p) with a 32-byte output. It refuses a work factor or salt
// outside the window before Argon2id runs, so a hostile challenge can neither make it allocate
// gigabytes nor reach Argon2id's panics on zero passes or lanes.
func SaltedPassword(pw, salt []byte, p Params) ([KeyLen]byte, error) {
	var salted [KeyLen]byte
	if violation := WindowViolation(p, len(salt)); violation != "" {
		return salted, fmt.Errorf("deriving a scram-argon2id key: %s", violation)
	}
	derived := argon2.IDKey(pw, salt, p.Iterations, p.MemoryKiB, p.Parallelism, KeyLen)
	copy(salted[:], derived)
	clear(derived)
	return salted, nil
}

// KeysFromSaltedPassword computes ClientKey = HMAC(SaltedPassword, "Client Key"), StoredKey =
// SHA-256(ClientKey) and ServerKey = HMAC(SaltedPassword, "Server Key"). It is separate from the
// Argon2id step so RFC 7677's PBKDF2 vector checks the arithmetic.
func KeysFromSaltedPassword(salted [KeyLen]byte) Keys {
	var keys Keys
	keys.ClientKey = hmacSHA256(salted[:], []byte(clientKeyLabel))
	keys.StoredKey = sha256.Sum256(keys.ClientKey[:])
	keys.ServerKey = hmacSHA256(salted[:], []byte(serverKeyLabel))
	return keys
}

// Derive runs SaltedPassword and KeysFromSaltedPassword, and zeroes SaltedPassword before it
// returns. It does not keep or change pw; wiping it is the caller's job.
func Derive(pw, salt []byte, p Params) (Keys, error) {
	salted, err := SaltedPassword(pw, salt, p)
	if err != nil {
		return Keys{}, err
	}
	keys := KeysFromSaltedPassword(salted)
	clear(salted[:])
	return keys, nil
}

// Proof is ClientProof = ClientKey XOR HMAC(StoredKey, AuthMessage).
func Proof(clientKey, storedKey [KeyLen]byte, authMessage []byte) [KeyLen]byte {
	clientSignature := hmacSHA256(storedKey[:], authMessage)
	var proof [KeyLen]byte
	subtle.XORBytes(proof[:], clientKey[:], clientSignature[:])
	clear(clientSignature[:])
	return proof
}

// Verify reports whether proof is a valid ClientProof for storedKey over authMessage: it recovers
// ClientKey as proof XOR ClientSignature and compares SHA-256 of it with storedKey in constant
// time. A proof whose length is not 32 is false.
func Verify(storedKey [KeyLen]byte, authMessage []byte, proof []byte) bool {
	if len(proof) != KeyLen {
		return false
	}
	clientSignature := hmacSHA256(storedKey[:], authMessage)
	var recoveredClientKey [KeyLen]byte
	subtle.XORBytes(recoveredClientKey[:], proof, clientSignature[:])
	recoveredStoredKey := sha256.Sum256(recoveredClientKey[:])
	clear(clientSignature[:])
	clear(recoveredClientKey[:])
	return subtle.ConstantTimeCompare(recoveredStoredKey[:], storedKey[:]) == 1
}

// ServerSignature is HMAC-SHA256(ServerKey, AuthMessage), sent in server-final.
func ServerSignature(serverKey [KeyLen]byte, authMessage []byte) [KeyLen]byte {
	return hmacSHA256(serverKey[:], authMessage)
}

// CheckServerSignature reports whether got is the ServerSignature over authMessage, compared in
// constant time.
func CheckServerSignature(serverKey [KeyLen]byte, authMessage, got []byte) bool {
	want := ServerSignature(serverKey, authMessage)
	return hmac.Equal(want[:], got)
}

// NewMaskNonce draws a mask nonce from crypto/rand. Only the node that masks draws it, never the
// client, so two credentials' masks repeat with probability 2^-128 whatever salts clients send
// (§3.2, review change R1).
func NewMaskNonce() ([MaskNonceLen]byte, error) {
	var maskNonce [MaskNonceLen]byte
	if _, err := rand.Read(maskNonce[:]); err != nil {
		return maskNonce, fmt.Errorf("drawing a mask nonce: %w", err)
	}
	return maskNonce, nil
}

// Mask is the pepper mask for one key of one credential: HMAC-SHA256(pepperKey, label || 0x00 ||
// maskNonce || salt), where label is LabelStoredKey or LabelServerKey (§3.2). The pepper must be
// reversible because the server uses both keys as HMAC keys, and an XOR mask is its smallest
// reversible form.
func Mask(pepperKey []byte, label string, maskNonce [MaskNonceLen]byte, salt []byte) ([KeyLen]byte, error) {
	if len(pepperKey) == 0 {
		return [KeyLen]byte{}, errors.New("masking a scram-argon2id key: the pepper key is empty")
	}
	if label != LabelStoredKey && label != LabelServerKey {
		return [KeyLen]byte{}, fmt.Errorf("masking a scram-argon2id key: %q is not one of the two mask labels", label)
	}
	mac := hmac.New(sha256.New, pepperKey)
	mac.Write([]byte(label))
	mac.Write([]byte{0x00})
	mac.Write(maskNonce[:])
	mac.Write(salt)
	var mask [KeyLen]byte
	sum := mac.Sum(nil)
	copy(mask[:], sum)
	clear(sum)
	return mask, nil
}

// MaskKey returns key XOR Mask(pepperKey, label, maskNonce, salt). XOR is its own inverse, so the
// same call masks a key for storage and unmasks a stored field.
func MaskKey(pepperKey []byte, label string, maskNonce [MaskNonceLen]byte, salt []byte, key [KeyLen]byte) ([KeyLen]byte, error) {
	mask, err := Mask(pepperKey, label, maskNonce, salt)
	if err != nil {
		return [KeyLen]byte{}, err
	}
	var masked [KeyLen]byte
	subtle.XORBytes(masked[:], key[:], mask[:])
	clear(mask[:])
	return masked, nil
}

// UnknownUserSalt is the salt a node challenges a name with when no enabled account holds it: a
// pure function of the pepper key and the name, so it is the same on every connection, from every
// node of a cluster and after every restart, and differs between names (§4.3, M12). Its first
// block is HMAC-SHA256(pepperKey, LabelUnknownUserSalt || 0x00 || name); a salt longer than one
// block (the window allows up to 64 bytes) continues with HMAC-SHA256(pepperKey,
// LabelUnknownUserSalt || 0x00 || name || 0x00 || i) for i = 1, 2, which stays injective because
// a username holds no 0x00 byte. saltLen is the length a created account's salt has.
func UnknownUserSalt(pepperKey []byte, name string, saltLen int) ([]byte, error) {
	if len(pepperKey) == 0 {
		return nil, errors.New("computing an unknown name's salt: the pepper key is empty")
	}
	if saltLen <= 0 || saltLen > authrules.MaxSaltLen {
		return nil, fmt.Errorf("computing an unknown name's salt: %d bytes is outside 1 to %d", saltLen, authrules.MaxSaltLen)
	}
	salt := make([]byte, 0, saltLen+KeyLen)
	for block := 0; len(salt) < saltLen; block++ {
		mac := hmac.New(sha256.New, pepperKey)
		mac.Write([]byte(LabelUnknownUserSalt))
		mac.Write([]byte{0x00})
		mac.Write([]byte(name))
		if block > 0 {
			mac.Write([]byte{0x00, byte(block)})
		}
		salt = mac.Sum(salt)
	}
	return salt[:saltLen], nil
}

func hmacSHA256(key, message []byte) [KeyLen]byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(message)
	var out [KeyLen]byte
	sum := mac.Sum(nil)
	copy(out[:], sum)
	clear(sum)
	return out
}
