package cli

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// retiredLoginTokenSymbols are the names of the login-token code that was removed: the flag, the
// environment variable, the options, the resume branch and the transport reasons. The internode
// cluster token and the auth.token.key file name are not here: they stay.
var retiredLoginTokenSymbols = []string{
	"AuthToken", "authToken", "auth-token", "AUTH_TOKEN", "WithToken", "bearerToken", "authWithToken",
	"AuthFailToken", "TOKEN_EXPIRED", "TOKEN_INVALID", "TOKEN_UNSUPPORTED", "TokenExpiresAt",
	"TokenDeadline", "isTokenFallback", "resumed by token",
}

// filesThatNameTheRetiredFlag are the files whose job is to refuse or to test the refusal of the
// retired -auth-token flag, so they must spell it.
var filesThatNameTheRetiredFlag = map[string]bool{
	"retired_flags.go":         true,
	"token_refusal_test.go":    true,
	"no_token_symbols_test.go": true,
	"no_token_texts_test.go":   true,
	"token_flag_echo_test.go":  true,
}

// TestNoTokenSymbolsRemain: no Go file of the CLI, the bench
// tree, edgewrite or cmd/ still carries login-token code. A server of this version takes no token,
// so any such code sends a frame the server refuses as EXCHANGE.
func TestNoTokenSymbolsRemain(t *testing.T) {
	for _, root := range []string{".", "../bench", "../edgewrite", "../cmd"} {
		// The public tree carries no bench tree; that root is walked only where it exists.
		if _, statErr := os.Stat(root); root == "../bench" && errors.Is(statErr, fs.ErrNotExist) {
			continue
		}
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || filesThatNameTheRetiredFlag[entry.Name()] {
				return nil
			}
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for _, symbol := range retiredLoginTokenSymbols {
				if strings.Contains(string(source), symbol) {
					t.Errorf("%s still names %q: login-token code was removed with the token wire fields", path, symbol)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scanning %s: %v", root, err)
		}
	}
}
