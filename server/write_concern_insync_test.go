package server

import (
	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Step 7.1: `majority` and `all` are counted over the copies that are in sync
// (spec §19.3.11).

// markerOf is the n of an entry document, or "" when it has none.
func markerOf(entry bson.Raw) string {
	n, _ := entry.Lookup("n").StringValueOK()
	return n
}

// poppedMarker is the n of the entry a pop's answer carries, or "" when it
// carries none: an error, an empty pop, or a pop whose entry was dropped.
func poppedMarker(answer *transport.Frame) string {
	if answer.Opcode == transport.OpError {
		return ""
	}
	items, ok := bson.Raw(answer.Payload).Lookup("items").ArrayOK()
	if !ok {
		return ""
	}
	elements, err := items.Elements()
	if err != nil || len(elements) == 0 {
		return ""
	}
	entry, ok := elements[0].Value().DocumentOK()
	if !ok {
		return ""
	}
	// A field pop's item wraps the element document; a bucket pop's is the entry.
	if element, wrapped := entry.Lookup("element").DocumentOK(); wrapped {
		return markerOf(element)
	}
	return markerOf(entry)
}
