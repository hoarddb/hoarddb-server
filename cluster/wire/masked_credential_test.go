package wire

import (
	"bytes"
	"testing"

	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/clusterpepper"
)

// maskedTestCredential is a user command credential whose StoredKey and ServerKey are fill bytes
// masked under key, as a proposing node masks a client's keys.
func maskedTestCredential(t *testing.T, key clusterpepper.Key, kid string, salt []byte, fill byte) cluster.UserCredential {
	t.Helper()
	nonce := [authscram.MaskNonceLen]byte{fill, 0x6E}
	cred := cluster.UserCredential{Salt: salt, MaskNonce: bytes.Clone(nonce[:]), Memory: authrules.MinArgon2MemoryKiB,
		Iterations: authrules.MinArgon2Iterations, Parallelism: 4, PepperKID: kid}
	for _, field := range []struct {
		label string
		dst   *[]byte
	}{{authscram.LabelStoredKey, &cred.StoredKey}, {authscram.LabelServerKey, &cred.ServerKey}} {
		mask, err := key.Mask(field.label, nonce, salt)
		if err != nil {
			t.Fatal(err)
		}
		for i := range mask {
			mask[i] ^= fill
		}
		*field.dst = mask[:]
	}
	return cred
}

// unmasksTo reports whether key unmasks row's stored_key field to fill bytes.
func unmasksTo(t *testing.T, key clusterpepper.Key, row cluster.UserRow, fill byte) bool {
	t.Helper()
	var nonce [authscram.MaskNonceLen]byte
	copy(nonce[:], row.MaskNonce)
	mask, err := key.Mask(authscram.LabelStoredKey, nonce, row.Salt)
	if err != nil {
		t.Fatal(err)
	}
	for i := range mask {
		if mask[i]^row.StoredKey[i] != fill {
			return false
		}
	}
	return true
}
