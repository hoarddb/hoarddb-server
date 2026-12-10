package main

import (
	"strings"
	"testing"
)

// TestFirstStartPromptForASeedlessFounder (A1a-7): a node that founds a cluster of one says so,
// says who can reach it (derived from the addresses it binds), and gives the connect command and
// the one-copy limit. It never mentions the single-node user file.
func TestFirstStartPromptForASeedlessFounder(t *testing.T) {
	cfg := clusterStartConfig(t, "node-a")
	note := firstStartNote(cfg, "root")
	for _, want := range []string{
		"cluster of one node",
		"this machine only",
		"Connect with: hoarddb -insecure -user root -password",
		"a cluster that holds one-copy data cannot take a node yet",
	} {
		if !strings.Contains(note, want) {
			t.Errorf("loopback note lacks %q:\n%s", want, note)
		}
	}
	if strings.Contains(note, "users.json") || strings.Contains(note, "created through the cluster") {
		t.Errorf("loopback note names the single-node file or the old wording:\n%s", note)
	}

	cfg.TCP.Listen = "0.0.0.0:7433"
	wide := firstStartNote(cfg, "root")
	if strings.Contains(wide, "this machine only") {
		t.Errorf("a note for a node that listens on every interface still says 'this machine only':\n%s", wide)
	}
	if !strings.Contains(wide, "0.0.0.0:7433") || !strings.Contains(wide, "cluster of one node") {
		t.Errorf("a wide-bind note must list the non-loopback bind and keep the cluster sentence:\n%s", wide)
	}
}
