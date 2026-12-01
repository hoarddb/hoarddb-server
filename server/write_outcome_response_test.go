package server

import (
	"github.com/hoarddb/hoarddb-bson/bson"
)

// copiesConfirmedOf reads the two numbers from an encoded response, and
// reports whether each key is present as a number.
func copiesConfirmedOf(payload []byte) (confirmed, factor int32, hasConfirmed, hasFactor bool) {
	raw := bson.Raw(payload)
	var confirmed64, factor64 int64
	if value, err := raw.LookupErr("copies_confirmed"); err == nil {
		confirmed64, hasConfirmed = value.AsInt64OK()
	}
	if value, err := raw.LookupErr("replication_factor"); err == nil {
		factor64, hasFactor = value.AsInt64OK()
	}
	return int32(confirmed64), int32(factor64), hasConfirmed, hasFactor
}
