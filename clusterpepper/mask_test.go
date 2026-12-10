package clusterpepper

import (
	"bytes"
	"testing"

	"github.com/hoarddb/hoarddb-server/authscram"
)

// TestKeyMaskIsAuthscramMaskUnderTheKey pins the cluster mask on a cluster member: the mask of a
// key field is authscram.Mask with the cluster password key's bytes, so the bytes stay inside this
// package and a member and the vector generator compute one mask. Two clusters' keys give two
// masks for one credential, and an unknown label is an error wrapped with the key's context.
func TestKeyMaskIsAuthscramMaskUnderTheKey(t *testing.T) {
	key := vectorPepper(t).Key(vectorClusterID())
	nonce := [authscram.MaskNonceLen]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	salt := bytes.Repeat([]byte{0x42}, 16)
	for _, label := range []string{authscram.LabelStoredKey, authscram.LabelServerKey} {
		got, err := key.Mask(label, nonce, salt)
		if err != nil {
			t.Fatalf("Mask(%q): %v", label, err)
		}
		want, err := authscram.Mask(key.bytes(), label, nonce, salt)
		if err != nil {
			t.Fatalf("authscram.Mask(%q): %v", label, err)
		}
		if got != want {
			t.Errorf("Mask(%q) = %x, want authscram.Mask under the key %x", label, got, want)
		}
		other := vectorClusterID()
		other[0] ^= 0xFF
		elsewhere, err := vectorPepper(t).Key(other).Mask(label, nonce, salt)
		if err != nil {
			t.Fatalf("Mask under another cluster's key: %v", err)
		}
		if elsewhere == got {
			t.Errorf("Mask(%q) is the same under two clusters' keys", label)
		}
	}
	if _, err := key.Mask("hoardDB scram-argon2id v1 client_key", nonce, salt); err == nil {
		t.Error("Mask took a label that is neither of the two mask labels")
	}
}
