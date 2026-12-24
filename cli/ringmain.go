package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ringConnectExit maps a failed dial to the exit table: a refused login is
// ExitAuth (never retry), anything else is ExitConnect (nothing was sent). Only the refusal
// counts: "reading the login reply" may be the server's per-host connection limit, which is
// retryable.
//
// The driver exports no predicate for a refused login (its marker error is unexported), so the
// wording is the marker: the driver's "the server refused the scram-argon2id login for ..." for a
// refusal the server gave, apart from RATE_LIMITED, which a retry clears; ErrPasswordChanged and
// ErrServerProofFailed, which end a Login for good; and the older ringclient's "rejected the
// login". TestALoginReplyThatNeverCameIsExitConnect and TestDriverDialRefusedLoginIsExitAuth pin
// them.
func ringConnectExit(err error) int {
	text := err.Error()
	switch {
	case errors.Is(err, ring.ErrPasswordChanged), errors.Is(err, ring.ErrServerProofFailed):
		return ExitAuth
	case strings.Contains(text, "refused the scram-argon2id login") && !strings.Contains(text, "(RATE_LIMITED)"):
		return ExitAuth
	case strings.Contains(text, "rejected the login"):
		return ExitAuth
	}
	return ExitConnect
}

// runRingSession is runSession for the ring engine. It dials through the
// shared ring dial (ringdial.go), which resolves the address, user and password
// exactly as the legacy session does and applies the trust rule, then runs the
// REPL or the piped statements.
func runRingSession(inv Invocation, flags *globalFlags, connection []CLIOption) int {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	client, addr, username, waiting, exit := dialDriverSessionWithWaiting(ctx, inv.Stderr, inv.Stdout, flags, connection)
	if client == nil {
		return exit
	}
	defer func() {
		if closeErr := client.Close(); closeErr != nil && !errors.Is(closeErr, ctx.Err()) {
			_, _ = fmt.Fprintf(inv.Stderr, "closing the connection: %v\n", closeErr)
		}
	}()
	stdoutTTY := false
	if file, ok := inv.Stdout.(*os.File); ok {
		info, statErr := file.Stat()
		stdoutTTY = statErr == nil && info.Mode()&os.ModeCharDevice != 0
	}
	_, _ = fmt.Fprintf(inv.Stdout, "Authenticated as %s\nConnected to %s\n", username, addr)
	options := []RingOption{WithRingTheme(resolveTheme(flags.theme, stdoutTTY)), WithRingPretty(flags.pretty), WithRingExtJSON(flags.extJSON), WithRingContinueOnError(flags.continueOnError), WithRingInput(inv.Stdin), WithRingIdentity(addr, username), WithRingWarnings(inv.Stderr)}
	if flags.noPager {
		options = append(options, WithRingNoPager())
	}
	options = append(options, WithRingPasswordSource(flags.passwordFile, flags.passwordStdin, inv.Stderr))
	session := NewRingSession(NewRingAPIWithWaiting(client, waiting), options...)
	if inv.StdinIsTerminal {
		return session.RunInteractive(ctx, inv.Stdout, !stdoutTTY || !terminalCanTakeEscapes())
	}
	return session.RunPiped(ctx, inv.Stdin, inv.Stdout, inv.Stderr)
}
