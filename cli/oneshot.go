package cli

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// oneShotOffline are the statements that need no server: a run made only of these never dials.
var oneShotOffline = map[string]bool{"help": true, "set": true}

// isExitStatement reports whether line is exit or quit, which Execute also treats as the end.
func isExitStatement(line string) bool {
	switch strings.ToLower(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(line), ";"))) {
	case "exit", "quit":
		return true
	}
	return false
}

// needsNewPassword reports whether a statement reads a new password.
func needsNewPassword(st Statement) bool {
	return st.Verb == "create user" || (st.Verb == "alter user" && ringText(st, "action") == "password")
}

// registerStdinPassword reads the first line of standard input into the redactor when
// --password-stdin gives it, so a statement that echoes it cannot reach a stream. It is called only on
// a path that ends the run, so consuming the line costs nothing.
func (flags *globalFlags) registerStdinPassword(inv Invocation) {
	if !flags.passwordStdin || flags.stdinPasswordRead {
		return
	}
	flags.stdinPasswordRead = true
	line, _ := bufio.NewReader(inv.Stdin).ReadString('\n')
	flags.secrets.Add(strings.TrimRight(line, "\r\n"))
}

// oneShotUsage prints a usage refusal and returns its exit code.
func oneShotUsage(inv Invocation, flags *globalFlags, format string, args ...any) int {
	text := fmt.Sprintf(format, args...)
	_, _ = fmt.Fprintf(inv.Stderr, "CLI error: %s\n", text)
	emitInvocationError(inv, flags, newInvocationError(text, ExitUsage))
	return ExitUsage
}

// preflightOneShot parses every statement before anything is dialled, then applies the refusals
// that make "a one-shot run never competes for stdin and never prompts" enforceable. The first
// problem stops the run, so a typo on line 50 cannot leave lines 1 to 49 half applied.
func preflightOneShot(inv Invocation, flags *globalFlags, statements []statement) ([]Statement, int, bool) {
	parsed := make([]Statement, 0, len(statements))
	selected := flags.db
	passwordStatements := 0
	allOffline := true
	for _, item := range statements {
		if isExitStatement(item.Text) {
			break
		}
		st, err := Parse(item.Text, selected)
		if err != nil {
			flags.registerStdinPassword(inv)
			text := fmt.Sprintf("statement %d (%s): %s", item.Index, item.Origin, terminalSafeText(err.Error()))
			_, _ = fmt.Fprintf(inv.Stderr, "CLI error: %s\n", text)
			if flags.json {
				// A parse error belongs to its statement, so it keeps that statement's index and origin.
				body := envelopeError(&RingError{Code: "PARSE_ERROR", Message: text, Exit: ExitUsage})
				emitObject(inv, flags, envelopeObject{FormatVersion: envelopeFormatVersion, Index: item.Index, Origin: item.Origin, Error: &body})
			}
			return nil, ExitUsage, false
		}
		if st.Verb == "use" {
			selected = ringText(st, "database")
		}
		if needsNewPassword(st) {
			passwordStatements++
		}
		if !oneShotOffline[st.Verb] {
			allOffline = false
		}
		parsed = append(parsed, st)
	}
	switch {
	case flags.sources.stdinCount() > 1:
		return nil, oneShotUsage(inv, flags, "-f - was given twice, and standard input can be read once. Put the statements in one file or one pipe"), false
	case flags.sources.stdinCount() > 0 && flags.passwordStdin:
		return nil, oneShotUsage(inv, flags, "-f - and --password-stdin would both read standard input. Give the new password with --password-file <0600 file>, or the statements with -c or -f <file>"), false
	case flags.passwordPrompt:
		return nil, oneShotUsage(inv, flags, "-password asks for the password on a terminal, and a -c or -f run never prompts. Set HOARDDB_ROOT_PASSWORD, or give -password=VALUE"), false
	case passwordStatements > 0 && flags.passwordFile == "" && !flags.passwordStdin:
		return nil, oneShotUsage(inv, flags, "a statement sets a new password, and a -c or -f run never prompts for one. Give --password-file <0600 file>, or --password-stdin with the password on standard input"), false
	case passwordStatements > 1 && flags.passwordStdin:
		return nil, oneShotUsage(inv, flags, "%d statements set a new password, and --password-stdin reads one line of standard input. Use --password-file <0600 file>, or run one statement per invocation", passwordStatements), false
	}
	// An empty parsed list (the run is only `exit`) is offline too: it has nothing to send.
	flags.offlineRun = allOffline
	return parsed, ExitOK, true
}

// runOneShot runs the -c and -f statements on one connection: results on stdout, everything else
// on stderr, the exit code of the first failure.
func runOneShot(inv Invocation, flags *globalFlags, connection []CLIOption, secrets *secretSet) int {
	statements, err := readSources(inv.Stdin, flags.sources)
	if err != nil {
		return oneShotUsage(inv, flags, "%s", terminalSafeText(err.Error()))
	}
	parsed, code, ok := preflightOneShot(inv, flags, statements)
	if !ok {
		return code
	}
	if code, ok := jsonPreflight(inv, flags, statements, parsed); !ok {
		return code
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var session *RingSession
	options := []RingOption{WithRingTheme(resolveTheme(flags.theme, false)), WithRingPretty(flags.pretty), WithRingExtJSON(flags.extJSON),
		WithRingNoPager(), WithRingWarnings(inv.Stderr), WithRingPasswordSource(flags.passwordFile, flags.passwordStdin, inv.Stderr), WithRingSecrets(secrets)}
	if flags.offlineRun {
		session = NewRingSession(nil, options...)
	} else {
		// Under --json the text a failed dial prints is also the message of the index 0 object.
		var dialText bytes.Buffer
		client, addr, username, waiting, exit := dialDriverSessionWithWaiting(ctx, io.MultiWriter(inv.Stderr, &dialText), inv.Stderr, flags, connection)
		if client == nil {
			emitInvocationError(inv, flags, newInvocationError(strings.TrimSpace(dialText.String()), exit))
			return exit
		}
		defer func() {
			if closeErr := client.Close(); closeErr != nil && !errors.Is(closeErr, ctx.Err()) {
				_, _ = fmt.Fprintf(inv.Stderr, "closing the connection: %v\n", closeErr)
			}
		}()
		session = NewRingSession(NewRingAPIWithWaiting(client, waiting), append(options, WithRingIdentity(addr, username))...)
	}
	configureOneShotSession(session, inv, flags)
	pendingUse := ""
	if flags.db != "" && !flags.offlineRun {
		if _, err := session.Execute(ctx, "use "+flags.db); err != nil {
			// A file that creates its --db database first cannot use it yet. Keep the run going
			// and apply the use right after that create succeeds; without such a statement the
			// failure belongs to the invocation, as before.
			creates := false
			for _, st := range parsed {
				if statementCreatesDatabase(st, flags.db) {
					creates = true
					break
				}
			}
			if !creates {
				return reportOneShotFailure(inv, flags, session, err)
			}
			pendingUse = flags.db
		}
	}
	return runOneShotStatements(ctx, oneShotJob{inv: inv, flags: flags, session: session, parsed: parsed, statements: statements, pendingUse: pendingUse})
}

// statementCreatesDatabase reports whether st is the create database of name.
func statementCreatesDatabase(st Statement, name string) bool {
	return st.Verb == "create database" && ringText(st, "database") == name
}

// oneShotSignals is the channel interrupts arrive on. A caller that supplies Invocation.Signals owns
// its registration; otherwise this registers for SIGINT and SIGTERM and the returned release undoes
// it. Registration happens here and only on the one-shot path, after the dial, so the REPL, piped
// mode and a hung dial keep the default disposition.
func oneShotSignals(inv Invocation) (<-chan os.Signal, func()) {
	if inv.Signals != nil {
		return inv.Signals, func() {}
	}
	channel := make(chan os.Signal, 2)
	signal.Notify(channel, os.Interrupt, syscall.SIGTERM)
	return channel, func() { signal.Stop(channel) }
}

// watchOneShotInterrupts sets the returned flag on the first signal. A second signal prints one line
// and ends the process through inv.Exit. The goroutine never closes the connection, never writes to
// stdout and never touches the session; stop ends it and waits for it.
func watchOneShotInterrupts(inv Invocation, signals <-chan os.Signal, seen func()) (*atomic.Bool, func()) {
	interrupted := &atomic.Bool{}
	done := make(chan struct{})
	var running sync.WaitGroup
	running.Add(1)
	go func() {
		defer running.Done()
		received := 0
		for {
			select {
			case _, open := <-signals:
				if !open {
					return
				}
				received++
				if received == 1 {
					interrupted.Store(true)
					if seen != nil {
						seen()
					}
					continue
				}
				_, _ = fmt.Fprintln(inv.Stderr, "interrupted again: exiting now; the statement in flight may or may not have been applied")
				if inv.Exit != nil {
					inv.Exit(ExitInterrupted)
				}
				return
			case <-done:
				return
			}
		}
	}()
	return interrupted, func() {
		close(done)
		running.Wait()
	}
}

// oneShotJob is what a one-shot run executes: the statements, the session to run them on and the
// streams and flags that report them.
type oneShotJob struct {
	inv        Invocation
	flags      *globalFlags
	session    *RingSession
	parsed     []Statement
	statements []statement
	// interruptSeen, when set, is called after the watcher records the first signal; tests use it to
	// wait for the flag instead of sleeping.
	interruptSeen func()
	// pendingUse is the --db database when the run itself creates it; use it after that create.
	pendingUse string
}

// runOneShotStatements runs the statements with the interrupt watcher in place: a signal stops the run
// between statements, and the statement in flight finishes and reports its true outcome.
func runOneShotStatements(ctx context.Context, job oneShotJob) int {
	signals, release := oneShotSignals(job.inv)
	defer release()
	interrupted, stop := watchOneShotInterrupts(job.inv, signals, job.interruptSeen)
	defer stop()
	if job.flags.json {
		return job.executeJSON(ctx, interrupted)
	}
	return job.executeText(ctx, interrupted)
}

// reportInterrupt tells the caller the run stopped after done of total statements: the index 0 object
// under --json, one stderr line otherwise.
func reportInterrupt(inv Invocation, flags *globalFlags, done, total int) int {
	failure := &InterruptedError{After: done, Total: total}
	_, _ = fmt.Fprintf(inv.Stderr, "CLI error: %s\n", failure.Error())
	emitInvocationError(inv, flags, &RingError{Code: "INTERRUPTED", Message: failure.Error(), Exit: ExitInterrupted, Err: failure})
	return ExitInterrupted
}

// executeText runs the statements in order and returns the code of the first failure.
func (job oneShotJob) executeText(ctx context.Context, interrupted *atomic.Bool) int {
	inv, flags, session, statements := job.inv, job.flags, job.session, job.statements
	exit := ExitOK
	pendingUse := job.pendingUse
	for done, item := range statements {
		if interrupted.Load() {
			return reportInterrupt(inv, flags, done, len(statements))
		}
		output, err := session.Execute(ctx, item.Text)
		ringPrint(inv.Stdout, output)
		switch {
		case errors.Is(err, ErrExit), errors.Is(err, errSessionEnded):
			return exit
		case err != nil:
			code := reportOneShotFailure(inv, flags, session, err)
			if exit == ExitOK {
				exit = code
			}
			if !flags.continueOnError {
				return exit
			}
		default:
			if pendingUse != "" && done < len(job.parsed) && statementCreatesDatabase(job.parsed[done], pendingUse) {
				if _, useErr := session.Execute(ctx, "use "+pendingUse); useErr != nil {
					code := reportOneShotFailure(inv, flags, session, useErr)
					if exit == ExitOK {
						exit = code
					}
					if !flags.continueOnError {
						return exit
					}
				} else {
					pendingUse = ""
				}
			}
		}
	}
	return exit
}

// reportOneShotFailure prints a failure that belongs to the invocation, as the --db refusal does.
func reportOneShotFailure(inv Invocation, flags *globalFlags, session *RingSession, err error) int {
	_, _ = fmt.Fprintf(inv.Stderr, "%s %s\n", session.theme.errorPrefix(), terminalSafeText(err.Error()))
	emitInvocationError(inv, flags, err)
	return ringExit(err)
}

// executeJSON answers every statement with one object: it runs on the session and its Result is
// the object's. The first failure stops the run unless --continue-on-error was given, and the exit code
// is the first failure's. Each failure prints its text line on stderr as text mode does.
func (job oneShotJob) executeJSON(ctx context.Context, interrupted *atomic.Bool) int {
	inv, flags, session, parsed, statements := job.inv, job.flags, job.session, job.parsed, job.statements
	exit := ExitOK
	pendingUse := job.pendingUse
	for i := range parsed {
		if interrupted.Load() {
			return reportInterrupt(inv, flags, i, len(parsed))
		}
		started := time.Now()
		item := statements[i]
		// jsonPreflight let only core verbs through, so every statement here has a result.
		output, err := session.Execute(ctx, item.Text)
		if err == nil {
			emitObject(inv, flags, envelopeObject{FormatVersion: envelopeFormatVersion, Index: item.Index, Origin: item.Origin, OK: true,
				ElapsedMS: elapsed(started), Result: output.Result})
			if pendingUse != "" && statementCreatesDatabase(parsed[i], pendingUse) {
				if _, useErr := session.Execute(ctx, "use "+pendingUse); useErr != nil {
					code := reportOneShotFailure(inv, flags, session, useErr)
					if exit == ExitOK {
						exit = code
					}
					if !flags.continueOnError {
						return exit
					}
				} else {
					pendingUse = ""
				}
			}
			continue
		}
		body := envelopeError(err)
		emitObject(inv, flags, envelopeObject{FormatVersion: envelopeFormatVersion, Index: item.Index, Origin: item.Origin, ElapsedMS: elapsed(started), Error: &body})
		_, _ = fmt.Fprintf(inv.Stderr, "%s %s\n", session.theme.errorPrefix(), terminalSafeText(err.Error()))
		code := ringExit(err)
		if exit == ExitOK {
			exit = code
		}
		if !flags.continueOnError {
			return exit
		}
	}
	return exit
}

// configureOneShotSession makes a session safe for a run nobody can answer. A one-shot run never
// prompts: preflightOneShot refused every case that would, and the refusal installed here stops a
// path it missed from reading the terminal. --password-stdin reads one line of standard input.
func configureOneShotSession(session *RingSession, inv Invocation, flags *globalFlags) {
	session.jsonMode = flags.json
	session.promptPassword = func() (string, error) {
		return "", ringPasswordUsage("a -c or -f run never prompts for a password. Give --password-file <0600 file>")
	}
	if flags.passwordStdin {
		scanner := bufio.NewScanner(inv.Stdin)
		session.script = func() (string, error) {
			if scanner.Scan() {
				return scanner.Text(), nil
			}
			if err := scanner.Err(); err != nil {
				return "", err
			}
			return "", io.EOF
		}
	}
}

// jsonPreflight stops a --json run whose statements include one with no --json result: a rest verb. It runs before
// the dial and before any statement, so the server sees nothing and no earlier statement is applied.
// A verb with no route row is refused too: a grammar form added without a row must not run unrouted.
func jsonPreflight(inv Invocation, flags *globalFlags, statements []statement, parsed []Statement) (int, bool) {
	if !flags.json {
		return ExitOK, true
	}
	for i, st := range parsed {
		if row, routed := lookupRoute(st.Verb); routed && row.Tier == tierCore {
			continue
		}
		failure := &JSONUnsupportedError{Verb: st.Verb}
		body := envelopeError(failure)
		emitObject(inv, flags, envelopeObject{FormatVersion: envelopeFormatVersion, Index: statements[i].Index, Origin: statements[i].Origin, Error: &body})
		_, _ = fmt.Fprintf(inv.Stderr, "CLI error: statement %d (%s): %s\n", statements[i].Index, statements[i].Origin, terminalSafeText(failure.Error()))
		return ExitUsage, false
	}
	return ExitOK, true
}
