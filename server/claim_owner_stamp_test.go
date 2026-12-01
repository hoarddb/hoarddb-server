package server

import (
	"encoding/hex"
	"testing"

	"github.com/hoarddb/hoarddb-server/store"
)

// Claim/ack build step 13: on a cluster the owner stamps lease_now (its own
// clock), lease_nonce and the result ceiling on a lease verb or a pop before
// the entry is logged, overwriting whatever a client sent, so every copy
// decodes the same values and composes the same lease.

// leaseBytesOf is a lease id a claim answered, decoded.
func leaseBytesOf(t *testing.T, lease string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(lease)
	if err != nil || len(raw) != store.LeaseIDBytes {
		t.Fatalf("lease id %q is not %d bytes of hex", lease, store.LeaseIDBytes)
	}
	return raw
}
