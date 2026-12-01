package main

import "testing"

func TestParseJoinNode(t *testing.T) {
	tests := []struct {
		name                        string
		spec                        string
		wantID, wantAddr, wantKeyID string
		wantErr                     bool
	}{
		{"with key id", "b@127.0.0.1:1010=SHA256:abc", "b", "127.0.0.1:1010", "SHA256:abc", false},
		{"without key id, for a v1.1.0 member", "b@127.0.0.1:1010", "b", "127.0.0.1:1010", "", false},
		{"no address", "b=SHA256:abc", "", "", "", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			gotID, gotAddr, gotKeyID, err := parseJoinNode(test.spec)
			if (err != nil) != test.wantErr {
				t.Fatalf("parseJoinNode(%q) error = %v, want error %v", test.spec, err, test.wantErr)
			}
			if gotID != test.wantID || gotAddr != test.wantAddr || gotKeyID != test.wantKeyID {
				t.Fatalf("parseJoinNode(%q) = %q, %q, %q; want %q, %q, %q", test.spec, gotID, gotAddr, gotKeyID, test.wantID, test.wantAddr, test.wantKeyID)
			}
		})
	}
}
