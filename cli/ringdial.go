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
	"or run 'hoarddb fingerprint <data_dir>/keys/server.crt' on the server's host, " +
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

// These are the words of the waiting notice: the driver waits out NO_QUORUM, LEASE_LAPSED,
// DECL_UNAVAILABLE and UNAVAILABLE by itself, and a command that printed nothing meanwhile would
// look hung.
const (
	retryFirstFormat = "Waiting for the cluster to serve (%s): retrying for up to %d s. %s\n"
	retryLaterFormat = "Still waiting for the cluster to serve (%s): %d s of %d s used. %s\n"
	retryStopText    = "Press Ctrl-C to stop; run 'nodes' to see which members are down."
)

// withDriverRetryNotice sets the Go driver's OnRetry to print the waiting lines on stderr. That
// driver waits out NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE and UNAVAILABLE by itself, and a
// command that printed nothing meanwhile would look hung. It is not the ring CLI's own client:
// ringclient/retry.go:passesByItself waits out NO_QUORUM and LEASE_LAPSED only. A dump's members
// share one writer, hence the lock.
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
// command line user has.
func driverConnectText(err error, addr string) string {
	var mismatch *trust.MismatchError
	if errors.As(err, &mismatch) {
		return pinMismatchText(mismatch, addr)
	}
	return driverAdviceText(err.Error())
}

// pinMismatchText is the one sentence for a key that no -fingerprint pins. addr is the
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

var (
	driverRequestIDAdvice = regexp.MustCompile(`To retry (?:it|a write) safely, pass WithRequestID\([0-9a-fA-F]+\)`)
	driverPinPlace        = regexp.MustCompile(`Options\.Fingerprints?(?:\[\d+\])?: `)
	driverPrefix          = regexp.MustCompile(`(^|: )ring: `)
)

// driverAdviceText rewrites the driver's error text for a command line user: the "ring: " prefix
// is dropped wherever it starts a wrapped message, and each piece of advice that names a Go API is
// replaced by the flag, variable or statement that does the same.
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
	text = strings.Replace(text, "reconnect with the new password (create a new Client with it)",
		"run the command again with the new password", 1)
	return strings.Replace(text, "Check the user name and the password in Options", ringLoginFix, 1)
}

// dialDriverForMembers is dialDriverForVerbUser for a verb that reads every member of a cluster
// (dump): each member has its own certificate, so -fingerprint may be given once per member, and
// the dial options come back so the other members are dialled with the same user, Login, trust
// and retry notice. Every member client is made from these options by ringDumpMemberOptions, so
// the argon2id key is derived once for the whole run.
func dialDriverForMembers(ctx context.Context, stderr io.Writer, fs *flag.FlagSet, connection *connectionFlags) (*ring.Client, string, ring.Options, int) {
	spec := connection.spec(flagWasProvided(fs, "address"))
	resolvedOptions, err := resolveConnection(spec)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, terminalSafeText(err.Error()))
		return nil, "", ring.Options{}, classify(err).Exit
	}
	resolved := NewCLI(resolvedOptions...)
	if resolved.username == "" || resolved.password == "" {
		_, _ = fmt.Fprintln(stderr, terminalSafeText(errNoCredentials().Error()))
		return nil, "", ring.Options{}, ExitUsage
	}
	first, rest := ringFingerprints(*connection.fingerprints)
	dial := ring.Options{
		Addr: resolved.addr, Login: ring.NewLogin(resolved.username, resolved.password),
		Insecure: *connection.insecure, Fingerprint: first, Fingerprints: rest,
		DialTimeout: ringDialTimeout,
		// The entry dial is a member client of this run too: one link, so a dump holds at
		// most 2 connections per member (the entry's own and the walk's client for it).
		PoolSize: 1,
	}
	// The options a member is dialled with are the ones this run waited on, so a member's
	// NO_QUORUM wait says so too.
	dial = withDriverRetryNotice(dial, stderr)
	if dial.Fingerprint == "" && len(dial.Fingerprints) == 0 && !dial.Insecure {
		_, _ = fmt.Fprintln(stderr, ringTrustRefusal)
		return nil, "", ring.Options{}, ExitConnect
	}
	// A verb's stdout is its report, so both dial streams are stderr.
	client, exit := dialDriver(ctx, stderr, stderr, dial)
	if client == nil {
		return nil, "", ring.Options{}, exit
	}
	return client, resolved.username, dial, ExitOK
}

// ringDumpMemberOptions is the dial options one client of the dump uses: the entry's user,
// Login, pins, timeouts and Insecure, the member's own address, and PoolSize 1 so a dump keeps
// one connection per member address. The driver derives its argon2id key once per
// Login (ring/login.go:NewLogin), so every member's options share the entry's *ring.Login rather
// than a copy that would derive it once per member.
func ringDumpMemberOptions(entry ring.Options, addr string) ring.Options {
	member := entry
	member.Addr = addr
	member.PoolSize = 1
	return member
}

// dialDriverSession is the driver dial of a session. It resolves the credentials from the
// connection options, applies the trust rule, dials, and returns the client, the address it
// dialed, the user it authenticated as and an exit code that is ExitOK when the client is open.
// -fingerprint may be given once per cluster member: routed calls dial the owning member,
// and a member with no pin is reached through the entry node instead.
func dialDriverSession(ctx context.Context, stderr, notice io.Writer, flags *globalFlags, connection []CLIOption) (*ring.Client, string, string, int) {
	client, addr, username, _, exit := dialDriverSessionWithWaiting(ctx, stderr, notice, flags, connection)
	return client, addr, username, exit
}

// dialDriverSessionWithWaiting is dialDriverSession plus the in-repo describe_node reader that
// carries the waiting members the pinned driver drops.
func dialDriverSessionWithWaiting(ctx context.Context, stderr, notice io.Writer, flags *globalFlags, connection []CLIOption) (*ring.Client, string, string, RingWaitingAPI, int) {
	resolved := NewCLI(connection...)
	if resolved.username == "" || resolved.password == "" {
		_, _ = fmt.Fprintln(stderr, terminalSafeText(errNoCredentials().Error()))
		return nil, "", "", nil, ExitUsage
	}
	flags.secrets.AddCredential(stderr, "login password", resolved.password)
	first, all := ringFingerprints(flags.fingerprints)
	options := ring.Options{
		Addr: resolved.addr, User: resolved.username, Password: resolved.password,
		Insecure: flags.insecure, Fingerprint: first, Fingerprints: all,
	}
	client, exit := dialDriver(ctx, stderr, notice, options)
	if client == nil {
		return nil, "", "", nil, exit
	}
	waiting := newRingWaitingDial(options.Addr, options.User, options.Password, options.Fingerprint, options.Fingerprints, options.Insecure)
	return client, options.Addr, resolved.username, waiting, exit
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
