package wire

import (
	"crypto/rand"
	"fmt"
)

// newDumpSnapshotID draws the random id of a dump snapshot session. It lives in its own file so the
// no-minting test can allow this one draw without exempting the rest of the dump entry code.
func newDumpSnapshotID() ([16]byte, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return id, fmt.Errorf("drawing a dump snapshot id: %w", err)
	}
	return id, nil
}
