package cluster

import (
	"regexp"
	"strings"
	"testing"
)

// TestRefusalTextsNameNoInternals pins BUG-1216: the bucket-missing and
// bucket-exists refusals show neither internal identifiers nor declaration
// mechanics.
func TestRefusalTextsNameNoInternals(t *testing.T) {
	rows := []struct {
		name string
		code Code
		cond Condition
		args map[string]string
	}{
		{"bucket not found", CodeNotFound, CondBucketNotFound, map[string]string{"bucket": "Nope", "db": "app"}},
		{"bucket exists", CodeBucketExists, CondBucketExists, map[string]string{
			"bucket": "B", "db": "app", "id16": "1689158082453787", "state": "active",
		}},
	}
	banned := []string{"declaration fetch", "_buckets", "this retry is old"}
	hexID := regexp.MustCompile(`\b[0-9a-f]{16}\b`)
	numericBucket := regexp.MustCompile(`\bbucket \d+\b`)
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			text := row.code.Text(row.cond, row.args)
			for _, word := range banned {
				if strings.Contains(text, word) {
					t.Errorf("the refusal contains %q: %s", word, text)
				}
			}
			if id := hexID.FindString(text); id != "" {
				t.Errorf("the refusal contains the hex id %q: %s", id, text)
			}
			if id := numericBucket.FindString(text); id != "" {
				t.Errorf("the refusal contains the numeric bucket id %q: %s", id, text)
			}
		})
	}
}
