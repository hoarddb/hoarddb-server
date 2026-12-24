package cli

import (
	"context"
	"io"
	"os"
	"os/signal"
	"syscall"
)

// verbStopContext is the context of a standalone verb's run. An interrupt cancels it, which is
// what cli/exitcodes.go promises for exit 4, and a run that sees it done stops at its next call,
// removes what it had half written and exits 4.
//
// When the Invocation carries a Signals channel the context follows that channel: a received
// signal or a closed channel cancels it, and the caller owns the registration. Without one the
// verb registers for SIGINT and SIGTERM itself and, after the first signal, releases the
// registration so a second one kills the process as usual.
func verbStopContext(inv Invocation) (context.Context, context.CancelFunc) {
	if inv.Signals != nil {
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			select {
			case <-inv.Signals:
				cancel()
			case <-ctx.Done():
			}
		}()
		return ctx, cancel
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	go func() {
		<-ctx.Done()
		stop()
	}()
	return ctx, stop
}

// writerIsTerminal reports whether w is a terminal file. Any other writer, such as a test's
// buffer, is not one.
func writerIsTerminal(w io.Writer) bool {
	file, isFile := w.(*os.File)
	return isFile && isTerminalFile(file)
}
