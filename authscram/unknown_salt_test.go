package authscram_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"testing"

	"github.com/hoarddb/hoarddb-server/authscram"
)

// spellHMAC is HMAC-SHA256(key, parts...) written out, independent of the package.
func spellHMAC(key []byte, parts ...[]byte) []byte {
	mac := hmac.New(sha256.New, key)
	for _, part := range parts {
		mac.Write(part)
	}
	return mac.Sum(nil)
}

// TestUnknownUserSaltIsTheSpecifiedHMAC: the first 32 bytes are
// HMAC-SHA256(K, "hoardDB unknown-user salt v1" || 0x00 || name), cut to the salt length; a longer
// salt continues with the counter blocks; the same inputs give the same salt and another name or
// key another.
func TestUnknownUserSaltIsTheSpecifiedHMAC(t *testing.T) {
	key := bytes.Repeat([]byte{0x5A}, 32)
	label := []byte("hoardDB unknown-user salt v1")
	first := spellHMAC(key, label, []byte{0x00}, []byte("nobody"))
	second := spellHMAC(key, label, []byte{0x00}, []byte("nobody"), []byte{0x00, 0x01})
	for _, saltLen := range []int{16, 32, 48, 64} {
		salt, err := authscram.UnknownUserSalt(key, "nobody", saltLen)
		if err != nil {
			t.Fatal(err)
		}
		want := append(append([]byte(nil), first...), second...)[:saltLen]
		if !bytes.Equal(salt, want) {
			t.Fatalf("a %d-byte unknown salt is %x, want %x", saltLen, salt, want)
		}
	}
	nobody, _ := authscram.UnknownUserSalt(key, "nobody", 16)
	somebody, _ := authscram.UnknownUserSalt(key, "somebody", 16)
	otherKey, _ := authscram.UnknownUserSalt(bytes.Repeat([]byte{0xA5}, 32), "nobody", 16)
	if bytes.Equal(nobody, somebody) || bytes.Equal(nobody, otherKey) {
		t.Fatal("another name or another key gave the same unknown salt")
	}
	for _, saltLen := range []int{0, 65} {
		if _, err := authscram.UnknownUserSalt(key, "nobody", saltLen); err == nil {
			t.Fatalf("a %d-byte unknown salt was computed; the window is 16 to 64", saltLen)
		}
	}
	if _, err := authscram.UnknownUserSalt(nil, "nobody", 16); err == nil {
		t.Fatal("an unknown salt was computed with no pepper key")
	}
}
