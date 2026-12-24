package cli

import (
	"flag"
	"fmt"
	"path/filepath"
	"strings"
)

// parseFlagsAnywhere parses fs's flags wherever they stand and returns the
// positional words in order. The flag package stops at the first non-flag, so
// `restore app.hoarddump --db app` would leave "--db" and "app" as
// positionals; the usage lines promise the flags may come last. Everything
// after a "--" is positional, as the flag package defines it.
func parseFlagsAnywhere(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return positional, nil
		}
		consumed := len(args) - len(rest)
		if consumed > 0 && args[consumed-1] == "--" {
			return append(positional, rest...), nil
		}
		positional = append(positional, rest[0])
		args = rest[1:]
	}
}

// validNameComponentForRestore rejects a database or bucket name that is
// unsafe as a single path component: empty, a NUL byte, an absolute path, a
// path separator, or "."/"..". Ingest of a directory reads names from file
// names, so a name that could climb out of the directory is refused there.
func validNameComponentForRestore(kind, name string) error {
	switch {
	case name == "":
		return fmt.Errorf("%s name is empty", kind)
	case strings.ContainsRune(name, 0):
		return fmt.Errorf("%s name %q contains a NUL byte", kind, name)
	case filepath.IsAbs(name):
		return fmt.Errorf("%s name %q is an absolute path", kind, name)
	case strings.ContainsAny(name, `/\`):
		return fmt.Errorf("%s name %q contains a path separator", kind, name)
	case name == "." || name == "..":
		return fmt.Errorf("%s name %q is a reserved path component", kind, name)
	}
	return nil
}
