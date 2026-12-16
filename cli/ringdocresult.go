package cli

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
)

// documentJSON is a document as a --json result carries it: a Relaxed Extended JSON object, so a date,
// an ObjectID and binary keep their type tags. It is a json.RawMessage, not a string. redactResult
// leaves it alone, but writeObject redacts the whole encoded line, so a registered credential in a
// document (as a value, inside a value, or as a key) is replaced with [REDACTED]; a credential that
// equals or sits inside an envelope key name such as elapsed_ms damages the line and the object
// becomes OUTPUT_WITHHELD. A body without _id_ gets the id the statement named, as the text path does.
// An int64 is a plain JSON number in relaxed mode, which a reader that parses numbers as doubles
// rounds above 2^53.
func documentJSON(id string, raw bson.Raw) (json.RawMessage, error) {
	var fields bson.D
	if len(raw) > 0 {
		if err := bson.Unmarshal(raw, &fields); err != nil {
			return nil, fmt.Errorf("the server sent a document that is not valid BSON: %w", err)
		}
	}
	if id != "" {
		if !slices.ContainsFunc(fields, func(field bson.E) bool { return field.Key == "_id_" }) {
			fields = append(fields, bson.E{Key: "_id_", Value: id})
		}
	}
	if fields == nil {
		fields = bson.D{}
	}
	text, err := bson.MarshalExtJSON(fields, false, false)
	if err != nil {
		return nil, fmt.Errorf("writing a document as Extended JSON: %w", err)
	}
	return json.RawMessage(text), nil
}

// expansionJSON is the --json form of one row's expansions: per expanded field, whether it resolved, the
// document when it did, and the reason when it did not.
func expansionJSON(answer bson.Raw) (map[string]any, error) {
	elements, err := answer.Elements()
	if err != nil {
		return nil, fmt.Errorf("the server sent an expansion that is not valid BSON: %w", err)
	}
	result := make(map[string]any, len(elements))
	for _, element := range elements {
		inner, ok := element.Value().DocumentOK()
		if !ok {
			return nil, fmt.Errorf("the server sent the expansion %q as something other than a document", element.Key())
		}
		if !inner.Lookup("expanded").Boolean() {
			reason := "not_found"
			if text, has := inner.Lookup("reason").StringValueOK(); has && text == "id_type" {
				reason = "id_type"
			}
			result[element.Key()] = map[string]any{"expanded": false, "reason": reason}
			continue
		}
		doc, ok := inner.Lookup("doc").DocumentOK()
		if !ok {
			return nil, fmt.Errorf("the server sent the expansion %q without its document", element.Key())
		}
		text, err := documentJSON("", doc)
		if err != nil {
			return nil, err
		}
		result[element.Key()] = map[string]any{"expanded": true, "document": text}
	}
	return result, nil
}

// writeResult is the --json result of an insert, update or delete: the key and the outcome word, plus the
// document only when the owner sent one back.
func writeResult(id string, written ring.WriteResult) (map[string]any, error) {
	result := map[string]any{"key": id, "outcome": written.Outcome}
	if written.Outcome == "applied_degraded" {
		result["copies"] = written.Copies
	}
	if written.DocumentTruncated {
		result["document_truncated"] = true
	}
	if len(written.Document) > 0 && !written.DocumentTruncated {
		document, err := documentJSON(id, written.Document)
		if err != nil {
			return nil, err
		}
		result["document"] = document
	}
	return result, nil
}

// missResult is the --json answer of a get of an absent key: found false, exit 0.
func missResult(database, bucket, id string, expired bool) map[string]any {
	result := map[string]any{"database": database, "bucket": bucket, "key": id, "found": false}
	if expired {
		result["expired"] = true
	}
	return result
}

// listResult is the --json result of one page of list.
func listResult(database, name string, page ring.EntryPage) (map[string]any, error) {
	documents := make([]any, 0, len(page.Entries))
	var expandedRows []any
	for i, entry := range page.Entries {
		document, err := documentJSON(entry.ID, entry.Body)
		if err != nil {
			return nil, err
		}
		documents = append(documents, document)
		if i < len(page.Expanded) {
			row, err := expansionJSON(page.Expanded[i])
			if err != nil {
				return nil, err
			}
			expandedRows = append(expandedRows, row)
		}
	}
	result := pageResult(map[string]any{"database": database, "bucket": name, "documents": documents}, page.More, page.Cursor)
	if expandedRows != nil {
		result["expanded"] = expandedRows
	}
	if page.ExpandFiltered > 0 {
		result["where_removed"] = page.ExpandFiltered
	}
	if page.Served != "" {
		result["served"] = page.Served
	}
	return result, nil
}
