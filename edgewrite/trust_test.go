package main

import (
	"strings"
	"testing"
)

func TestEdgewriteRefusesUnpinnedRemoteAddress(t *testing.T) {
	if _, err := trustFor("db.example:7433", ""); err == nil || !strings.Contains(err.Error(), "-fingerprint SHA256:<hex>") {
		t.Fatalf("an unpinned remote address must be refused with the remedy: %v", err)
	}
	if _, err := trustFor("127.0.0.1:7433", ""); err != nil {
		t.Errorf("loopback needs no pin: %v", err)
	}
	if _, err := trustFor("db.example:7433", "SHA256:abcd"); err != nil {
		t.Errorf("a pinned address is accepted: %v", err)
	}
}
