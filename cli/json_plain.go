package cli

import (
	"bytes"
	"encoding/json"
)

// plainJSON is json.Marshal without HTML escaping. The CLI prints JSON for a person to read, and
// encoding/json's default would show the stored id u21>u7 as u21>u7 (BUG-0909).
func plainJSON(v any) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

// plainJSONIndent is plainJSON with json.MarshalIndent's layout.
func plainJSONIndent(v any, prefix, indent string) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent(prefix, indent)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}
