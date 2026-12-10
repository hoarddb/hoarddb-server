package cli

import (
	"errors"
	"flag"
	"fmt"
	"strings"
)

// retiredTokenFlagName is the flag a login token used to be passed with. A server of this
// version takes no token: it logs in by a challenge-response exchange of the user's
// password. The flag stays registered only so a script that still passes it is told what to
// pass instead of "flag provided but not defined".
const retiredTokenFlagName = "auth-token"

// errTokenFlagRetired is the refusal of the retired flag, with the fix.
var errTokenFlagRetired = errors.New("login tokens no longer exist, so the server accepts only a user and a password: " +
	"pass -user <name> -password (or set HOARDDB_ROOT_USER and HOARDDB_ROOT_PASSWORD)")

// retiredTokenFlag refuses every use of the retired flag, with or without a value.
type retiredTokenFlag struct{}

func (retiredTokenFlag) String() string { return "" }

func (retiredTokenFlag) IsBoolFlag() bool { return true }

func (retiredTokenFlag) Set(string) error { return errTokenFlagRetired }

// withoutRetiredTokenValue drops the value from -auth-token=VALUE and --auth-token=VALUE, up to
// a "--", so the flag is refused as the bare flag is. The value is a credential, and the flag
// package quotes the value of any flag it refuses ("invalid boolean value %q"), which would print
// it on stderr. RunMain applies it before the session or a verb parses its flags.
func withoutRetiredTokenValue(args []string) []string {
	cleaned := make([]string, len(args))
	copy(cleaned, args)
	for i, arg := range cleaned {
		if arg == "--" {
			break
		}
		if strings.HasPrefix(arg, "-"+retiredTokenFlagName+"=") || strings.HasPrefix(arg, "--"+retiredTokenFlagName+"=") {
			cleaned[i] = "-" + retiredTokenFlagName
		}
	}
	return cleaned
}

// registerRetiredTokenFlag adds the refusing flag to fs and replaces the flag package's default
// usage, which would list it, with one that does not. A caller that sets its own fs.Usage later
// keeps it.
func registerRetiredTokenFlag(fs *flag.FlagSet) {
	fs.Var(retiredTokenFlag{}, retiredTokenFlagName, "retired")
	fs.Usage = func() {
		_, _ = fmt.Fprintf(fs.Output(), "Usage of %s:\n", fs.Name())
		printFlagDefaults(fs)
	}
}

// printFlagDefaults prints fs's flags as flag.PrintDefaults does, without the retired flag: a
// flag that only refuses is not one a user may pass.
func printFlagDefaults(fs *flag.FlagSet) {
	shown := flag.NewFlagSet(fs.Name(), flag.ContinueOnError)
	shown.SetOutput(fs.Output())
	fs.VisitAll(func(registered *flag.Flag) {
		if registered.Name == retiredTokenFlagName {
			return
		}
		shown.Var(registered.Value, registered.Name, registered.Usage)
		shown.Lookup(registered.Name).DefValue = registered.DefValue
	})
	shown.PrintDefaults()
}
