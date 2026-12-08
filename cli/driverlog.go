package cli

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
)

// The driver logs through slog and names ring.Options fields a command line user cannot set.
// These are its literal messages, matched here so the CLI can say the same thing in its own words.
const (
	driverInsecureMessage  = "TLS certificate verification disabled by an explicit insecure trust policy"
	driverUntrustedMessage = "a cluster member's certificate is not pinned, so requests for its documents go through another node"
	driverCapMessage       = "the server's per-address connection limit is reached; this Client keeps to the connections it has"
)

// driverLogTarget is where one command's rewritten driver records go: its stderr, and the address
// it dialled, named in the untrusted-member line as the node that serves the member's documents.
type driverLogTarget struct {
	out   io.Writer
	entry string
}

// driverLogTargetPointer is the running command's target, nil between commands. It is replaced at
// each dial and cleared when the command's context ends, so a late record finds no writer.
var driverLogTargetPointer atomic.Pointer[driverLogTarget]

// driverLogWrite serialises the lines of concurrent dials (a dump dials a member per goroutine).
var driverLogWrite sync.Mutex

// driverLogInstall serialises the check-and-wrap in installDriverLog.
var driverLogInstall sync.Mutex

// installDriverLog puts the driver filter in front of the slog default and points it at this
// command's stderr. The filter wraps once: a dial finding it already installed only moves the
// target, so a second dial does not nest it. The wrapped handler is whatever was the default
// (installClientLogger's, with its level and -debug), except slog's built-in default, which is
// replaced rather than wrapped (driverLogNext), so everything but the driver's own records keeps
// its behaviour. The target is released when ctx ends.
func installDriverLog(ctx context.Context, stderr io.Writer, entry string) {
	target := &driverLogTarget{out: stderr, entry: entry}
	driverLogInstall.Lock()
	defer driverLogInstall.Unlock()
	if _, wrapped := slog.Default().Handler().(*driverLogFilter); !wrapped {
		slog.SetDefault(slog.New(&driverLogFilter{next: driverLogNext(slog.Default().Handler())}))
	}
	driverLogTargetPointer.Store(target)
	context.AfterFunc(ctx, func() { driverLogTargetPointer.CompareAndSwap(target, nil) })
}

// builtinSlogHandlerType is the type of the handler slog installs before any call to SetDefault,
// which is the handler a process has under go test and before installClientLogger. It is
// unexported, so the type name is the only way to recognise it.
const builtinSlogHandlerType = "*slog.defaultHandler"

// driverLogNext is the handler the filter wraps. It must never be slog's built-in default handler:
// that one writes by calling log.Output, and slog.SetDefault points log's output back at this
// filter, so the record re-enters Handle while log's mutex is already held and the process
// deadlocks (golang/go#61892; SetDefault's own guard covers only an unwrapped default). A process
// that has not installed the client logger yet gets a plain stderr handler at the same level
// instead; every other handler is wrapped as before, keeping its level and its stream.
func driverLogNext(handler slog.Handler) slog.Handler {
	if fmt.Sprintf("%T", handler) == builtinSlogHandlerType {
		return slog.NewTextHandler(os.Stderr, nil)
	}
	return handler
}

// driverLogFilter turns the driver's records into the CLI's lines and hands every other
// record, with its level and attributes, to the handler it wraps.
type driverLogFilter struct {
	next slog.Handler
}

// Enabled asks the wrapped handler, so the command's log level (and -debug) still decide.
func (filter *driverLogFilter) Enabled(ctx context.Context, level slog.Level) bool {
	return filter.next.Enabled(ctx, level)
}

// Handle drops the insecure record, which the CLI already printed as insecureWarning, rewrites
// the untrusted-member and cap records into one stderr line each, and passes the rest on.
func (filter *driverLogFilter) Handle(ctx context.Context, record slog.Record) error {
	var line string
	switch record.Message {
	case driverInsecureMessage:
		return nil
	case driverUntrustedMessage, driverCapMessage:
		target := driverLogTargetPointer.Load()
		if target == nil {
			return nil
		}
		attrs := map[string]string{}
		record.Attrs(func(attr slog.Attr) bool {
			attrs[attr.Key] = attr.Value.String()
			return true
		})
		if record.Message == driverUntrustedMessage {
			line = fmt.Sprintf("Member %s at %s is not pinned, so its documents are reached through %s. "+
				"To reach it directly, pass -fingerprint once more with the fingerprint %s printed when it started",
				attrs["member"], attrs["address"], target.entry, attrs["member"])
		} else {
			line = fmt.Sprintf("The server at %s admits no more connections from this host, so this command keeps to the %s it has. "+
				"Close other hoarddb sessions on this host, or raise HOARDDB_TCP_MAX_CONNS_PER_IP (tcp.max_conns_per_ip) on the server",
				attrs["address"], attrs["open"])
		}
		driverLogWrite.Lock()
		defer driverLogWrite.Unlock()
		if _, err := fmt.Fprintln(target.out, terminalSafeText(line)); err != nil {
			return fmt.Errorf("writing the driver log line: %w", err)
		}
		return nil
	}
	return filter.next.Handle(ctx, record)
}

// WithAttrs wraps the next handler's answer so the filter stays in front.
func (filter *driverLogFilter) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &driverLogFilter{next: filter.next.WithAttrs(attrs)}
}

// WithGroup wraps the next handler's answer so the filter stays in front.
func (filter *driverLogFilter) WithGroup(name string) slog.Handler {
	return &driverLogFilter{next: filter.next.WithGroup(name)}
}
