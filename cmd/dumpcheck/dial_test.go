package main

import (
	"strings"
	"testing"
)

func TestDumpcheckRefusesUnpinnedRemoteAddress(t *testing.T) {
	connection := login{addrs: "db.example:7433", user: "admin", password: "pw"}
	_, err := connection.dial(t.Context())
	if err == nil || !strings.Contains(err.Error(), "-fingerprint SHA256:<hex>") {
		t.Fatalf("an unpinned remote address must be refused with the remedy: %v", err)
	}
}
