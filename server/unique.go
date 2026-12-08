package server

import (
	"errors"

	"github.com/hoarddb/hoarddb-server/store"
)

// uniqueRefusal returns the unique index refusal inside err, labelled with the
// bucket it was refused on, or nil when err is not one. The mutating handlers
// answer an ordinary failure as a Success:false response, which reaches the
// client with no error code; a duplicate is returned as the error instead, so
// the wire carries ErrDuplicateKey and a driver can branch on it (build doc §4
// F-2(a)). The refusal is returned bare, not in the store's wrap chain, so it
// reads the same from every path that produces it (§4 F-2(b)).
func uniqueRefusal(bucket string, err error) error {
	var duplicate *store.DuplicateKeyError
	if !errors.As(err, &duplicate) {
		return nil
	}
	duplicate.Bucket = bucket
	indexUniqueRefusals.Inc()
	return duplicate
}

// The owner's outcome for an entry, carried to its replicas (ReplEntry.
// OwnerOutcome, build doc S-5). Unknown is the zero value on purpose: an owner
// from before the field never sets it, and a replica then reports nothing.
const (
	ownerOutcomeApplied int32 = 1
)
