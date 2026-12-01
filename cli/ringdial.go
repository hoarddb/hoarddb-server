package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
	"github.com/hoarddb/hoarddb-go/ring"
)

// ringDialTimeout bounds the ring dial: the TCP and TLS connect and the AUTH
// round trip. The same bound the legacy session uses.
const ringDialTimeout = 20 * time.Second

// ringTrustRefusal is the one text for a ring dial that trusts no server. The
// session and the verbs share it, so the two cannot drift apart.
const ringTrustRefusal = "The CLI trusts no server by default. Pass -fingerprint SHA256:<hex> (the server prints it when it starts), " +
	"or -insecure for a node you started yourself on this machine"

// ringLoginFix replaces the driver's "check Options" sentence after a refused login: a CLI user
// sets no Options, so the sentence names the flags and the environment this command read.
const ringLoginFix = "Check the user name and password this command was given (-user and -password, or HOARDDB_ROOT_USER and HOARDDB_ROOT_PASSWORD)"

// driverLoginFixMarker is where the driver's login-refused text turns to its Options advice;
// everything from here on is replaced by ringLoginFix.
const driverLoginFixMarker = ". Check the user name and the password in Options"

// driverCapFixPrefix is the start of the driver's connection-limit advice, which names
// Options.PoolSize; driverCapFixTail is where the part a CLI user can follow resumes.
const (
	driverCapFixPrefix = "To fix it, lower Options.PoolSize"
	driverCapFixTail   = "or raise HOARDDB_TCP_MAX_CONNS_PER_IP"
	ringCapFixLead     = "To fix it, close other hoarddb sessions on this host, "
)

// ringFingerprints splits the repeatable -fingerprint flag into the pin the driver reads as
// Options.Fingerprint (the first) and the other distinct pins for Options.Fingerprints. Each cluster
// member has its own certificate, so a CLI that reaches members directly takes one pin each.
func ringFingerprints(pins []string) (first string, all []string) {
	if len(pins) == 0 {
		return "", nil
	}
	// The driver reads Fingerprint and then Fingerprints as one list, so the first pin is left out
	// of the rest and a pin given twice counts once: its mismatch text lists each key once.
	seen := map[string]bool{strings.ToLower(pins[0]): true}
	for _, pin := range pins[1:] {
		if !seen[strings.ToLower(pin)] {
			seen[strings.ToLower(pin)] = true
			all = append(all, pin)
		}
	}
	return pins[0], all
}

// withDriverRetryNotice sets the driver's OnRetry to print the waiting lines on stderr. The driver
// waits out NO_QUORUM, LEASE_LAPSED and DECL_UNAVAILABLE by itself, and a command that printed
// nothing meanwhile would look hung (rule 3). A dump's members share one writer, hence the lock.
func withDriverRetryNotice(options ring.Options, stderr io.Writer) ring.Options {
	var lock sync.Mutex
	options.OnRetry = func(notice ring.RetryNotice) {
		lock.Lock()
		defer lock.Unlock()
		if notice.Attempt <= 1 {
			_, _ = fmt.Fprintf(stderr, retryFirstFormat, notice.Code, int(notice.Limit/time.Second), retryStopText)
			return
		}
		_, _ = fmt.Fprintf(stderr, retryLaterFormat, notice.Code, int(notice.Elapsed/time.Second), int(notice.Limit/time.Second), retryStopText)
	}
	return options
}

// dialDriver applies ring mode's trust rule to options and dials the driver once. It returns
// the open client and ExitOK, or nil and the exit code of the refusal: a trust rule that pins
// nothing is ExitConnect before any byte is sent, and a failed dial is classified by
// ringConnectExit. Refusals go to stderr; the insecure warning goes to notice, the stream the
// caller owns for it (the session's transcript on stdout, a verb's report on stderr). The
// driver's own log records are installed first, so the first dial already speaks CLI.
func dialDriver(ctx context.Context, stderr, notice io.Writer, options ring.Options) (*ring.Client, int) {
	if options.Fingerprint == "" && len(options.Fingerprints) == 0 && !options.Insecure {
		_, _ = fmt.Fprintln(stderr, ringTrustRefusal)
		return nil, ExitConnect
	}
	installDriverLog(ctx, stderr, options.Addr)
	if options.Insecure {
		_, _ = fmt.Fprint(notice, insecureWarning(options.Addr))
	}
	options.DialTimeout = ringDialTimeout
	options = withDriverRetryNotice(options, stderr)
	dialCtx, cancel := context.WithTimeout(ctx, ringDialTimeout)
	defer cancel()
	client, err := ring.Dial(dialCtx, options)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to connect to %s: %s\n", options.Addr, terminalSafeText(driverConnectText(err, options.Addr)))
		return nil, ringConnectExit(err)
	}
	return client, ExitOK
}

// driverConnectText is the sentence a failed driver dial prints after "Failed to connect to A:".
// The driver's texts are written for a program that sets ring.Options; these name the flags a
// command line user has (rule 3).
func driverConnectText(err error, addr string) string {
	var mismatch *trust.MismatchError
	if errors.As(err, &mismatch) {
		return pinMismatchText(mismatch, addr)
	}
	return driverAdviceText(err.Error())
}

// pinMismatchText is the one sentence for a key that no -fingerprint pins (§7). addr is the
// address to name when the error does not carry one.
func pinMismatchText(mismatch *trust.MismatchError, addr string) string {
	if mismatch.Address != "" {
		addr = mismatch.Address
	}
	return fmt.Sprintf("the server presented %s, and -fingerprint pins %s. If %s printed %s when it started, pass that to -fingerprint; "+
		"if not, something else is answering at %s", mismatch.Presented, strings.Join(mismatch.Pins, ", "), addr, mismatch.Presented, addr)
}

// unknownWriteReadBack replaces the driver's "pass WithRequestID(<hex>)" advice, which a command
// line user cannot follow, with the read that shows whether the write landed. Its quoted statement
// is parsed by TestOneGrammarForEveryQuotedFix.
const unknownWriteReadBack = "Read the document back with 'db.<bucket>[\"<id>\"].get()' before running the write again"

// driverUnknownOutcomeMarker is the phrase both of the driver's unknown-outcome texts share
// (ring/lone.go unknownWriteError and ring/link.go, v0.1.3). The driver exports no predicate for an
// unknown outcome and its error type is unexported, so the wording is the only marker every path
// carries; the tests pin it.
const driverUnknownOutcomeMarker = "may or may not have applied it"

var (
	driverRequestIDAdvice = regexp.MustCompile(`To retry (?:it|a write) safely, pass WithRequestID\([0-9a-fA-F]+\)`)
	driverPinPlace        = regexp.MustCompile(`Options\.Fingerprints?(?:\[\d+\])?: `)
	driverPrefix          = regexp.MustCompile(`(^|: )ring(?:client)?: `)
)

// driverAdviceText rewrites the driver's error text for a command line user: the "ring: " and
// "ringclient: " prefixes are dropped wherever they start a wrapped message, and each piece of
// advice that names a Go API is replaced by the flag, variable or statement that does the same.
func driverAdviceText(text string) string {
	for driverPrefix.MatchString(text) {
		text = driverPrefix.ReplaceAllString(text, "$1")
	}
	if cut := strings.Index(text, driverLoginFixMarker); cut >= 0 {
		text = text[:cut] + ". " + ringLoginFix
	}
	if start := strings.Index(text, driverCapFixPrefix); start >= 0 {
		if tail := strings.Index(text, driverCapFixTail); tail > start {
			text = text[:start] + ringCapFixLead + text[tail:]
		}
	}
	text = driverRequestIDAdvice.ReplaceAllLiteralString(text, unknownWriteReadBack)
	text = driverPinPlace.ReplaceAllLiteralString(text, "-fingerprint: ")
	text = strings.Replace(text, "send fewer requests at once, or raise Options.PoolSize",
		"check that the server is not overloaded and that the network between this host and it is healthy", 1)
	text = strings.Replace(text, "with Fingerprint, that it matches", "with -fingerprint, that it matches", 1)
	return strings.Replace(text, "Check the user name and the password in Options", ringLoginFix, 1)
}

// dialDriverSession is the driver dial of a session. It resolves the credentials from the
// connection options, applies the trust rule, dials, and returns the client, the address it
// dialed, the user it authenticated as and an exit code that is ExitOK when the client is open.
// -fingerprint may be given once per cluster member (D4): routed calls dial the owning member,
// and a member with no pin is reached through the entry node instead.
func dialDriverSession(ctx context.Context, stderr, notice io.Writer, flags *globalFlags, connection []CLIOption) (*ring.Client, string, string, int) {
	resolved := NewCLI(connection...)
	if resolved.username == "" || resolved.password == "" {
		_, _ = fmt.Fprintln(stderr, terminalSafeText(errNoCredentials().Error()))
		return nil, "", "", ExitUsage
	}
	first, all := ringFingerprints(flags.fingerprints)
	options := ring.Options{
		Addr: resolved.addr, User: resolved.username, Password: resolved.password,
		Insecure: flags.insecure, Fingerprint: first, Fingerprints: all,
	}
	client, exit := dialDriver(ctx, stderr, notice, options)
	return client, options.Addr, resolved.username, exit
}

// dialDriverForVerb is dialDriverSession for a standalone verb. It resolves the verb's
// connection flags the way the legacy verbs do (the flags, then the configuration file, then the
// environment) and dials. The notices and the insecure warning go to stderr: a verb's stdout is
// its report.
func dialDriverForVerb(ctx context.Context, stderr io.Writer, fs *flag.FlagSet, connection *connectionFlags) (*ring.Client, int) {
	client, _, exit := dialDriverForVerbUser(ctx, stderr, fs, connection)
	return client, exit
}

// dialDriverForVerbUser is dialDriverForVerb with the name the verb authenticated as, for a
// report that says whose view it shows.
func dialDriverForVerbUser(ctx context.Context, stderr io.Writer, fs *flag.FlagSet, connection *connectionFlags) (*ring.Client, string, int) {
	spec := connection.spec(flagWasProvided(fs, "address"))
	options, err := resolveConnection(spec)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, terminalSafeText(err.Error()))
		return nil, "", classify(err).Exit
	}
	resolved := NewCLI(options...)
	if resolved.username == "" || resolved.password == "" {
		_, _ = fmt.Fprintln(stderr, terminalSafeText(errNoCredentials().Error()))
		return nil, "", ExitUsage
	}
	first, all := ringFingerprints(*connection.fingerprints)
	dial := ring.Options{
		Addr: resolved.addr, User: resolved.username, Password: resolved.password,
		Insecure: *connection.insecure, Fingerprint: first, Fingerprints: all,
	}
	client, exit := dialDriver(ctx, stderr, stderr, dial)
	if client == nil {
		return nil, "", exit
	}
	return client, resolved.username, ExitOK
}
