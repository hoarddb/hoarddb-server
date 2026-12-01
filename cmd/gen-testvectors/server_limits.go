package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// serverLimitsFileName is the file beside v1.json that holds the server's user limits. A driver's
// constants for them (the Go driver's A1 codec and its Argon2id window) are asserted equal to this
// file by a test in clients/wire, so a limit the server changes fails the driver's build before it
// fails a user. The file is generated here and read there: the BSL generator reads only the server,
// the Apache test reads only a generated file, and nothing imports across the licence line.
const serverLimitsFileName = "server-limits.json"

// serverLimits is the content of serverLimitsFileName. Every number is read from the server's own
// constant, never typed here.
type serverLimits struct {
	Format  string `json:"format"`
	License string `json:"license"`

	MaxUsers      int `json:"max_users"`
	MaxUserGrants int `json:"max_user_grants"`
	MaxUserResult int `json:"max_user_result_bytes"`

	MaxManyElements int `json:"max_many_elements"`

	MinSaltLen    int `json:"min_salt_len"`
	MaxSaltLen    int `json:"max_salt_len"`
	Argon2HashLen int `json:"argon2_hash_len"`

	MinArgon2MemoryKiB  int `json:"min_argon2_memory_kib"`
	MaxArgon2MemoryKiB  int `json:"max_argon2_memory_kib"`
	MinArgon2Iterations int `json:"min_argon2_iterations"`
	MaxArgon2Iterations int `json:"max_argon2_iterations"`
	MinArgon2Threads    int `json:"min_argon2_threads"`
	MaxArgon2Threads    int `json:"max_argon2_threads"`
}

// currentServerLimits is the file's content at this commit.
func currentServerLimits() serverLimits {
	return serverLimits{
		Format:              "hoarddb-server-limits/1",
		License:             "Apache-2.0",
		MaxUsers:            authrules.MaxUsers,
		MaxUserGrants:       wire.MaxUserGrants,
		MaxUserResult:       wire.MaxUserResult,
		MaxManyElements:     wire.MaxManyElements,
		MinSaltLen:          authrules.MinSaltLen,
		MaxSaltLen:          authrules.MaxSaltLen,
		Argon2HashLen:       authrules.Argon2HashLen,
		MinArgon2MemoryKiB:  authrules.MinArgon2MemoryKiB,
		MaxArgon2MemoryKiB:  authrules.MaxArgon2MemoryKiB,
		MinArgon2Iterations: authrules.MinArgon2Iterations,
		MaxArgon2Iterations: authrules.MaxArgon2Iterations,
		MinArgon2Threads:    authrules.MinArgon2Threads,
		MaxArgon2Threads:    authrules.MaxArgon2Threads,
	}
}

// encodeServerLimits is the file's bytes: indented and newline-terminated, so two generations
// compare byte for byte.
func encodeServerLimits() ([]byte, error) {
	encoded, err := json.MarshalIndent(currentServerLimits(), "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encoding the server limits: %w", err)
	}
	return append(encoded, '\n'), nil
}

// writeServerLimits writes the limits file into dir.
func writeServerLimits(dir string) (string, error) {
	encoded, err := encodeServerLimits()
	if err != nil {
		return "", err
	}
	target := filepath.Join(dir, serverLimitsFileName)
	if err := os.WriteFile(target, encoded, 0o644); err != nil {
		return "", fmt.Errorf("writing %s: %w", target, err)
	}
	return target, nil
}

// checkServerLimits compares the limits file beside vectorPath with the current content. It
// returns nil when they are byte for byte the same.
func checkServerLimits(vectorPath string) error {
	target := filepath.Join(filepath.Dir(vectorPath), serverLimitsFileName)
	committed, err := os.ReadFile(target)
	if err != nil {
		return fmt.Errorf("reading the committed server limits: %w (regenerate with 'make vectors')", err)
	}
	current, err := encodeServerLimits()
	if err != nil {
		return err
	}
	if !bytes.Equal(committed, current) {
		return fmt.Errorf("%s does not match the server at this commit; regenerate with 'make vectors' and review the diff: a limit that changed is a change to every driver", target)
	}
	return nil
}
