package cli

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// tokenWord finds the word "token" in a message text.
var tokenWord = regexp.MustCompile(`(?i)\btokens?\b`)

// tokenTextsThatStay are the phrases a message text may still say "token" in: the internode
// cluster token and its file, the auth.token.key file name, struct tags, and the refusals that
// say login tokens are gone. Anything else names a login token as if it still existed.
var tokenTextsThatStay = regexp.MustCompile(`(?i)` + strings.Join([]string{
	`cluster(?:'s)? token`, `cluster[.-]token`, `auth\.token\.key`, `this cluster's token`,
	`^(?:bson|json):"token"$`, `^token$`, `^auth-token$`, `the current token`,
	`"?token"? (?:field|file)`, `holds no token`, `the token in one`, `not on a token`,
	`login tokens no longer exist`, `no login token exists`, `no token exists`, `a token's expiry`,
	`token-signing key`, `password or token at login`, `resumption token`, `token sent`, `carries a token`,
}, "|"))

// TestNoMessageTextPromisesALoginToken (final review F6): no message text of the server,
// the transport, ringclient or the CLI still tells a user that login tokens exist (that rejected
// tokens count toward a limit, or that a node refuses token refreshes). TestNoTokenSymbolsRemain
// scans identifiers; this scans the string literals a user reads.
func TestNoMessageTextPromisesALoginToken(t *testing.T) {
	for _, root := range []string{".", "../server", "../transport", "../ringclient", "../config"} {
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			files := token.NewFileSet()
			file, err := parser.ParseFile(files, path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(node ast.Node) bool {
				literal, ok := node.(*ast.BasicLit)
				if !ok || literal.Kind != token.STRING {
					return true
				}
				text, err := strconv.Unquote(literal.Value)
				if err != nil {
					return true
				}
				if tokenWord.MatchString(tokenTextsThatStay.ReplaceAllString(text, "")) {
					t.Errorf("%s: a message text names a login token, which logins no longer use: %q", files.Position(literal.Pos()), text)
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatalf("scanning %s: %v", root, err)
		}
	}
}
