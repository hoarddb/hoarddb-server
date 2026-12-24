package main

import (
	"flag"
	"strings"
	"testing"
)

func TestAuditFix64InsecureRemoteAddressIsRefused(t *testing.T) {
	t.Setenv("DURABILITY_DRILL_PASSWORD", "pw")
	check := func(addr string) error {
		var tgt target
		flags := flag.NewFlagSet("x", flag.ContinueOnError)
		tgt.register(flags)
		if err := flags.Parse([]string{"--addr", addr, "--insecure"}); err != nil {
			t.Fatal(err)
		}
		return tgt.validate("write")
	}
	if err := check("db.example:7433"); err == nil || !strings.Contains(err.Error(), "--fingerprint") {
		t.Fatalf("--insecure to a remote address must be refused with the pin flag: %v", err)
	}
	if err := check("127.0.0.1:7433"); err != nil {
		t.Fatalf("this machine is allowed: %v", err)
	}
}
