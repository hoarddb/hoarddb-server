package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// The dials of this file are for the verbs still on the older client: dump, restore, ingest
// and the users link still speak ringclient. They were moved here unchanged from ringdial.go, which now dials the
// hoarddb-go driver for the session and for the newer verbs.

// ringFingerprintTwiceText refuses a pin on more than one server: a ring
// session talks to one node.
const ringFingerprintTwiceText = "-fingerprint is given more than once, and the CLI pins one server: give the fingerprint of the node at -address"

// ringRedial re-dials the ring with the options of the first dial, for a sender
// whose connection died mid-run. The first client is finished for good
// (ringclient.Client.fail), so a sender that must resend a frame takes a new
// client from here and keeps its request id.
type ringRedial func(ctx context.Context) (*ringclient.Client, error)

// ringFingerprint picks the one pinned fingerprint out of the repeatable flag.
// It reports false after printing the refusal when the flag was given twice.
func ringFingerprint(stderr io.Writer, fingerprints []string) (string, bool) {
	if len(fingerprints) > 1 {
		_, _ = fmt.Fprintln(stderr, ringFingerprintTwiceText)
		return "", false
	}
	if len(fingerprints) == 1 {
		return fingerprints[0], true
	}
	return "", true
}

// dialRingTrusted applies ring mode's trust rule to dial and dials once. It
// returns the open client and ExitOK, or nil and the exit code of the refusal:
// a trust rule that pins nothing is ExitConnect before any byte is sent, and a
// failed dial is classified by ringConnectExit. Refusals go to stderr; the
// insecure warning goes to notice, which is the stream the caller owns for it
// (the session's transcript on stdout, a verb's report on stderr).
func dialRingTrusted(ctx context.Context, stderr, notice io.Writer, dial ringclient.Options) (*ringclient.Client, int) {
	if dial.Fingerprint == "" && len(dial.Fingerprints) == 0 && !dial.Insecure {
		_, _ = fmt.Fprintln(stderr, ringTrustRefusal)
		return nil, ExitConnect
	}
	if dial.Insecure {
		_, _ = fmt.Fprint(notice, insecureWarning(dial.Addr))
	}
	dialCtx, cancel := context.WithTimeout(ctx, ringDialTimeout)
	defer cancel()
	client, err := ringclient.Dial(dialCtx, dial)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to connect to %s: %s\n", dial.Addr, terminalSafeText(strings.TrimPrefix(err.Error(), "ringclient: ")))
		return nil, ringConnectExit(err)
	}
	return client, ExitOK
}

// dialRingForVerb is the ring dial for a standalone verb. It resolves the verb's
// connection flags the way the dump, restore and ingest verbs do (the flags, then the
// configuration file, then the environment), dials the ring, and returns the
// client, a redial for a connection that dies mid-run, and the exit code. The
// notices and the insecure warning go to stderr: a verb's stdout is its report.
func dialRingForVerb(ctx context.Context, stderr io.Writer, fs *flag.FlagSet, connection *connectionFlags) (*ringclient.Client, ringRedial, int) {
	client, _, redial, exit := dialRingForVerbUser(ctx, stderr, fs, connection)
	return client, redial, exit
}

// dialRingForVerbUser is dialRingForVerb with the name the session
// authenticated as: a dump's header records which user's view its file holds,
// and its report says the same, so the dial that resolved the credentials is
// the one place that knows (section 3.2 item 1).
func dialRingForVerbUser(ctx context.Context, stderr io.Writer, fs *flag.FlagSet, connection *connectionFlags) (*ringclient.Client, string, ringRedial, int) {
	client, user, _, redial, exit := dialRingVerb(ctx, stderr, fs, connection, false)
	return client, user, redial, exit
}

// dialRingForMembers is dialRingForVerbUser for a verb that reads every member of a cluster
// (dump, restore): each member has its own certificate, so -fingerprint may be given once per
// member, and the dial options come back so the other members are dialled with the same user,
// password and trust. The first connection still has to match one of the pins.
func dialRingForMembers(ctx context.Context, stderr io.Writer, fs *flag.FlagSet, connection *connectionFlags) (*ringclient.Client, string, ringclient.Options, ringRedial, int) {
	return dialRingVerb(ctx, stderr, fs, connection, true)
}

// dialRingVerb is the one dial of the standalone verbs; manyPins accepts -fingerprint more than
// once.
func dialRingVerb(ctx context.Context, stderr io.Writer, fs *flag.FlagSet, connection *connectionFlags, manyPins bool) (*ringclient.Client, string, ringclient.Options, ringRedial, int) {
	spec := connection.spec(flagWasProvided(fs, "address"))
	options, err := resolveConnection(spec)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, terminalSafeText(err.Error()))
		return nil, "", ringclient.Options{}, nil, classify(err).Exit
	}
	resolved := NewCLI(options...)
	if resolved.username == "" || resolved.password == "" {
		_, _ = fmt.Fprintln(stderr, terminalSafeText(errNoCredentials().Error()))
		return nil, "", ringclient.Options{}, nil, ExitUsage
	}
	dial := ringclient.Options{
		Addr: resolved.addr, User: resolved.username, Password: resolved.password,
		Insecure: *connection.insecure, OnRetry: ringRetryNotice(stderr),
	}
	if manyPins {
		dial.Fingerprints = append([]string(nil), *connection.fingerprints...)
	} else {
		fingerprint, ok := ringFingerprint(stderr, *connection.fingerprints)
		if !ok {
			return nil, "", ringclient.Options{}, nil, ExitUsage
		}
		dial.Fingerprint = fingerprint
	}
	if dial.Fingerprint == "" && len(dial.Fingerprints) == 0 && !dial.Insecure {
		_, _ = fmt.Fprintln(stderr, ringTrustRefusal)
		return nil, "", ringclient.Options{}, nil, ExitConnect
	}
	// A verb's stdout is its report, so both dial streams are stderr.
	client, exit := dialRingTrusted(ctx, stderr, stderr, dial)
	if client == nil {
		return nil, "", ringclient.Options{}, nil, exit
	}
	return client, resolved.username, dial, func(ctx context.Context) (*ringclient.Client, error) { return redialRing(ctx, dial) }, ExitOK
}

// redialRing opens a second connection with the options of the first. It does
// not print: the sender that resends a frame owns the message and the exit code
// of a redial that fails too (outcome unknown, exit 8).
func redialRing(ctx context.Context, dial ringclient.Options) (*ringclient.Client, error) {
	dialCtx, cancel := context.WithTimeout(ctx, ringDialTimeout)
	defer cancel()
	client, err := ringclient.Dial(dialCtx, dial)
	if err != nil {
		return nil, fmt.Errorf("re-dialing %s: %w", dial.Addr, err)
	}
	return client, nil
}

// usersDialError is the failure to open the users link's connection. ringFailure maps it like a
// failed dial: a refused login is ExitAuth, anything else ExitConnect.
type usersDialError struct {
	addr string
	err  error
}

func (failed *usersDialError) Error() string {
	return "connecting for the user statements: " + driverConnectText(failed.err, failed.addr)
}

func (failed *usersDialError) Unwrap() error { return failed.err }

// usersLinkFor builds the lazily dialled ringclient connection of the session's user statements
// from the same address, credentials and pins as the session's own dial. Nothing is dialled
// until a user statement runs, and the insecure warning is not repeated.
func usersLinkFor(stderr io.Writer, flags *globalFlags, connection []CLIOption) *ringUsersLink {
	resolved := NewCLI(connection...)
	first, all := ringFingerprints(flags.fingerprints)
	options := ringclient.Options{
		Addr: resolved.addr, User: resolved.username, Password: resolved.password,
		Insecure: flags.insecure, Fingerprint: first, Fingerprints: all, OnRetry: ringRetryNotice(stderr),
	}
	return newRingUsersLink(func(ctx context.Context) (ringUsersClient, error) {
		dialCtx, cancel := context.WithTimeout(ctx, ringDialTimeout)
		defer cancel()
		client, err := ringclient.Dial(dialCtx, options)
		if err != nil {
			return nil, &usersDialError{addr: options.Addr, err: err}
		}
		return client, nil
	})
}
