package cli

import (
	"encoding/json"
	"path/filepath"
	"testing"
)

// requireFormatVersionFirst checks the shape version of a verb's --json object (spec Q30): it is
// the first member, so a script can branch on it before reading anything else.
func requireFormatVersionFirst(t *testing.T, verb, stdout string) {
	t.Helper()
	var object map[string]any
	if err := json.Unmarshal([]byte(stdout), &object); err != nil {
		t.Fatalf("%s --json is not one object: %v\n%s", verb, err, stdout)
	}
	if got, isNumber := object["format_version"].(float64); !isNumber || got != 1 {
		t.Errorf("%s --json format_version is %v, want 1\n%s", verb, object["format_version"], stdout)
	}
	const prefix = `{"format_version":1,`
	if len(stdout) < len(prefix) || stdout[:len(prefix)] != prefix {
		t.Errorf("%s --json does not start with format_version:\n%s", verb, stdout)
	}
}

// TestVerbJSONAnnouncesFormatVersion: dump, restore and ingest --json each carry
// format_version 1 as the first member (DUMP_FV = add).
func TestVerbJSONAnnouncesFormatVersion(t *testing.T) {
	addr, client := newRingDriverHost(t)
	dumpTestDatabase(t, client, "fvsrc")

	outPath := filepath.Join(t.TempDir(), "fv.hoarddump")
	code, stdout, stderr := dumpOnHost(t, addr, "--out", outPath, "--json")
	if code != ExitOK {
		t.Fatalf("dump: exit %d\nstderr: %s", code, stderr)
	}
	requireFormatVersionFirst(t, "dump", stdout)

	code, stdout, stderr = restoreOnHost(t, addr, outPath, "--db", "fvsrc", "--as", "fvsrc_restored", "--json")
	if code != ExitOK {
		t.Fatalf("restore: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	requireFormatVersionFirst(t, "restore", stdout)

	input := writeTextFile(t, "fv.jsonl", "{\"_id\":\"a\",\"name\":\"Ann\"}\n")
	code, stdout, stderr = ingestOnHost(t, addr, input, "--into", "app.fvusers", "--json")
	if code != ExitOK {
		t.Fatalf("ingest: exit %d\nstderr: %s", code, stderr)
	}
	requireFormatVersionFirst(t, "ingest", stdout)
}

// TestDumpAndRestoreExitCodesForConnectAndAuth: a failed connect is 6 and a refused
// credential is 7 for dump and restore, as it already is for ingest (DUMP_EXIT = move).
func TestDumpAndRestoreExitCodesForConnectAndAuth(t *testing.T) {
	addr, client := newRingDriverHost(t)
	dumpTestDatabase(t, client, "exitsrc")
	file := filepath.Join(t.TempDir(), "exit.hoarddump")
	if code, _, stderr := dumpOnHost(t, addr, "--out", file); code != ExitOK {
		t.Fatalf("dump to make a file: exit %d\n%s", code, stderr)
	}
	dead := []string{"-address", "127.0.0.1:1", "-user", "root", "-password=x", "-insecure"}
	wrong := []string{"-address", addr, "-user", "root", "-password=wrong", "-insecure"}

	cases := []struct {
		name string
		run  func(extra []string) (int, string)
		want int
		args []string
	}{
		{"dump dead listener", func(a []string) (int, string) { c, _, e := runRingDumpForTest(t, a...); return c, e }, ExitConnect, append([]string{"--out", filepath.Join(t.TempDir(), "a")}, dead...)},
		{"dump wrong password", func(a []string) (int, string) { c, _, e := runRingDumpForTest(t, a...); return c, e }, ExitAuth, append([]string{"--out", filepath.Join(t.TempDir(), "b")}, wrong...)},
		{"restore dead listener", func(a []string) (int, string) { c, _, e := runRingRestoreForTest(t, a...); return c, e }, ExitConnect, append([]string{file}, dead...)},
		{"restore wrong password", func(a []string) (int, string) { c, _, e := runRingRestoreForTest(t, a...); return c, e }, ExitAuth, append([]string{file}, wrong...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if code, stderr := tc.run(tc.args); code != tc.want {
				t.Errorf("exit %d, want %d:\n%s", code, tc.want, stderr)
			}
		})
	}
}
