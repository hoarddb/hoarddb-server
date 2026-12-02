package cli

import (
	"errors"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// The two bridges of this file serve the verbs still on the older client: dump, restore and
// ingest hand a *ringclient.Error to ringFailure, and ingest still creates its bucket over
// ringclient. The file goes when those verbs move to the driver.

// ringclientFailure reads a refusal of the older client: a *ringclient.Error keeps its code,
// text and exit status. It returns nil for anything else, which ringFailure classifies by text.
func ringclientFailure(err error) *RingError {
	var refusal *ringclient.Error
	if errors.As(err, &refusal) {
		return &RingError{Code: refusal.Code.String(), Message: refusal.Message, Exit: refusal.Code.Exit(), Err: err}
	}
	return nil
}

// ringclientDecls converts the declaration the session infers (driver types) for ingest, which
// still creates its bucket over ringclient. The two struct types are field-identical, but
// Go cannot convert the nested aggregate slices.
func ringclientDecls(fields []ring.FieldDecl) []ringclient.FieldDecl {
	declared := make([]ringclient.FieldDecl, len(fields))
	for i, field := range fields {
		declared[i] = ringclient.FieldDecl{Name: field.Name, Type: field.Type, ExpirePath: field.ExpirePath, Of: field.Of}
		for _, aggregate := range field.Aggregates {
			declared[i].Aggregates = append(declared[i].Aggregates, ringclient.AggregateDecl{Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By})
		}
	}
	return declared
}
