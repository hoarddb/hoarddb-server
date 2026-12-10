package server

import (
	"errors"
	"fmt"
	"net"
	"syscall"
)

// bindError is what a listener that could not bind reports. Its text names the key, the
// variable and the fix; Unwrap keeps the operating system's error reachable, so callers
// that retry on syscall.EADDRINUSE still match it with errors.Is.
type bindError struct {
	message string
	cause   error
}

func (e *bindError) Error() string { return e.message }

func (e *bindError) Unwrap() error { return e.cause }

// listenBindError turns the failure of net.Listen on addr into a bindError. key is the
// configuration key that chose the address and env its variable; role names the listener
// for the cases that are not a taken port.
func listenBindError(role, addr, key, env string, cause error) error {
	if errors.Is(cause, syscall.EADDRINUSE) {
		return &bindError{
			message: fmt.Sprintf("cannot listen on %s (%s): the port is in use. Is another hoardDB running? "+
				"Stop it, or set HOARDDB_LISTEN=127.0.0.1:<free port> and HOARDDB_TCP_LISTEN=127.0.0.1:<free port> "+
				"to run two nodes on one machine.", addr, key),
			cause: cause,
		}
	}
	reason := cause.Error()
	var opErr *net.OpError
	if errors.As(cause, &opErr) && opErr.Err != nil {
		reason = opErr.Err.Error()
	}
	return &bindError{
		message: fmt.Sprintf("cannot listen on %s (%s) for the %s: %s. Set %s to an address this machine can bind, then restart.",
			addr, key, role, reason, env),
		cause: cause,
	}
}
