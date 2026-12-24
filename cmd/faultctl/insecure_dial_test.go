package main

import (
	"strings"
	"testing"
)

func TestAuditFix62InsecureRemoteAddressIsRefused(t *testing.T) {
	t.Setenv("FAULTCTL_PASSWORD", "pw")
	_, err := parseLoadFlags("write", []string{"--addr", "db.example:7433", "--insecure"})
	if err == nil || !strings.Contains(err.Error(), "--fingerprint") {
		t.Fatalf("--insecure to a remote address must be refused with the pin flag: %v", err)
	}
	if _, err := parseLoadFlags("write", []string{"--addr", "127.0.0.1:7433", "--insecure"}); err != nil {
		t.Fatalf("this machine is allowed: %v", err)
	}
}
