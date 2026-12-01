package main

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"testing"

	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestServerLimitsComeFromTheServersConstants: the numbers in server-limits.json equal the server's
// exported constants, and the generator names each of them, so a number typed in by hand would be noticed.
func TestServerLimitsComeFromTheServersConstants(t *testing.T) {
	encoded, err := encodeServerLimits()
	if err != nil {
		t.Fatal(err)
	}
	var generated serverLimits
	if err := json.Unmarshal(encoded, &generated); err != nil {
		t.Fatal(err)
	}
	want := map[string][2]int{
		"max_users":             {generated.MaxUsers, authrules.MaxUsers},
		"max_user_grants":       {generated.MaxUserGrants, wire.MaxUserGrants},
		"max_user_result_bytes": {generated.MaxUserResult, wire.MaxUserResult},
		"max_many_elements":     {generated.MaxManyElements, wire.MaxManyElements},
		"min_salt_len":          {generated.MinSaltLen, authrules.MinSaltLen},
		"max_salt_len":          {generated.MaxSaltLen, authrules.MaxSaltLen},
		"argon2_hash_len":       {generated.Argon2HashLen, authrules.Argon2HashLen},
		"min_argon2_memory_kib": {generated.MinArgon2MemoryKiB, authrules.MinArgon2MemoryKiB},
		"max_argon2_memory_kib": {generated.MaxArgon2MemoryKiB, authrules.MaxArgon2MemoryKiB},
		"min_argon2_iterations": {generated.MinArgon2Iterations, authrules.MinArgon2Iterations},
		"max_argon2_iterations": {generated.MaxArgon2Iterations, authrules.MaxArgon2Iterations},
		"min_argon2_threads":    {generated.MinArgon2Threads, authrules.MinArgon2Threads},
		"max_argon2_threads":    {generated.MaxArgon2Threads, authrules.MaxArgon2Threads},
	}
	for name, pair := range want {
		if pair[0] != pair[1] || pair[0] == 0 {
			t.Errorf("%s is %d in the file and %d in the server", name, pair[0], pair[1])
		}
	}

	parsed, err := parser.ParseFile(token.NewFileSet(), "server_limits.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	named := map[string]bool{}
	ast.Inspect(parsed, func(node ast.Node) bool {
		if selector, ok := node.(*ast.SelectorExpr); ok {
			if pkg, ok := selector.X.(*ast.Ident); ok && (pkg.Name == "authrules" || pkg.Name == "wire") {
				named[pkg.Name+"."+selector.Sel.Name] = true
			}
		}
		return true
	})
	for _, constant := range []string{"authrules.MaxUsers", "wire.MaxUserGrants", "wire.MaxUserResult", "wire.MaxManyElements", "authrules.MinSaltLen", "authrules.MaxSaltLen",
		"authrules.Argon2HashLen", "authrules.MinArgon2MemoryKiB", "authrules.MaxArgon2MemoryKiB", "authrules.MinArgon2Iterations",
		"authrules.MaxArgon2Iterations", "authrules.MinArgon2Threads", "authrules.MaxArgon2Threads"} {
		if !named[constant] {
			t.Errorf("server_limits.go does not read %s: a hand-typed number would drift", constant)
		}
	}
}

// TestServerLimitsFileIsWrittenAndCheckedWithTheVectors: the file is written beside v1.json by the
// same run and compared by the check, and a drifted copy is refused with the fix.
func TestServerLimitsFileIsWrittenAndCheckedWithTheVectors(t *testing.T) {
	dir := t.TempDir()
	if _, err := writeServerLimits(dir); err != nil {
		t.Fatal(err)
	}
	vectorPath := filepath.Join(dir, vectorFileName)
	if err := checkServerLimits(vectorPath); err != nil {
		t.Fatalf("a file just written does not check: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, serverLimitsFileName), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkServerLimits(vectorPath); err == nil {
		t.Fatal("a drifted limits file passed the check")
	}
	if err := checkServerLimits(filepath.Join(t.TempDir(), vectorFileName)); err == nil {
		t.Fatal("a missing limits file passed the check")
	}
}

// TestServerLimitsFileIsCommitted: the committed file is the one the server's constants produce.
func TestServerLimitsFileIsCommitted(t *testing.T) {
	if _, err := os.Stat(committedVectorsPath); err != nil {
		t.Skipf("no committed vectors to sit beside: %v", err)
	}
	if err := checkServerLimits(committedVectorsPath); err != nil {
		t.Fatal(err)
	}
}
