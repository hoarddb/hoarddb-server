package cli

import (
	"crypto/tls"
	"errors"
	"flag"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestTokenFlagsAreRefusedWithTheFix: a server of this version takes no login token, so
// -auth-token is refused wherever a session or a verb reads its connection flags, and the
// refusal names the flags that do log in. Before the flag was refused it parsed and the CLI
// sent a token the server refuses as EXCHANGE.
func TestTokenFlagsAreRefusedWithTheFix(t *testing.T) {
	flagSets := map[string]func() *flag.FlagSet{
		"session": func() *flag.FlagSet {
			fs := flag.NewFlagSet("session", flag.ContinueOnError)
			registerGlobalFlags(fs)
			return fs
		},
		"verbs": func() *flag.FlagSet {
			fs := flag.NewFlagSet("verbs", flag.ContinueOnError)
			registerConnectionFlags(fs)
			return fs
		},
	}
	for name, newFlagSet := range flagSets {
		for _, spelling := range []string{"-auth-token=abc", "--auth-token=abc", "-auth-token"} {
			t.Run(name+" "+spelling, func(t *testing.T) {
				fs := newFlagSet()
				fs.SetOutput(io.Discard)
				err := fs.Parse([]string{spelling})
				if err == nil {
					t.Fatalf("%s parsed: the flag still exists", spelling)
				}
				for _, fix := range []string{"-user", "-password", "no longer"} {
					if !strings.Contains(err.Error(), fix) {
						t.Errorf("refusal %q does not say %q", err, fix)
					}
				}
			})
		}
	}
}

// TestRunMainRefusesTheTokenFlagAsUsage: the session exits 1 (usage), not 7, because nothing was
// sent to a server.
func TestRunMainRefusesTheTokenFlagAsUsage(t *testing.T) {
	code, _, stderr := runMainCapturing(t, "-auth-token", "abc", "-address", "127.0.0.1:1")
	if code != ExitUsage {
		t.Fatalf("exit %d, want %d (usage)", code, ExitUsage)
	}
	if !strings.Contains(stderr, "-user") || !strings.Contains(stderr, "no longer") {
		t.Fatalf("stderr does not explain the refusal:\n%s", stderr)
	}
}

// TestHelpDoesNotListTheRetiredTokenFlag: a flag that only refuses has no place in the list of
// flags a user may pass.
func TestHelpDoesNotListTheRetiredTokenFlag(t *testing.T) {
	_, _, sessionHelp := runMainCapturing(t, "-h")
	if strings.Contains(sessionHelp, "auth-token") {
		t.Errorf("hoarddb -h lists -auth-token:\n%s", sessionHelp)
	}
	_, _, dumpHelp := runMainCapturing(t, "dump", "-h")
	if strings.Contains(dumpHelp, "auth-token") {
		t.Errorf("hoarddb dump -h lists -auth-token:\n%s", dumpHelp)
	}
}

// startCountingRefusalServer answers every AUTH frame with an AUTH_FAIL of reason and counts the
// frames it was sent.
func startCountingRefusalServer(t *testing.T, reason transport.AuthFailReason) (address string, authFrames *atomic.Int32) {
	t.Helper()
	tlsConfig, _, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatalf("TLS config: %v", err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", tlsConfig)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	authFrames = new(atomic.Int32)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				frame, err := transport.DecodeFrame(conn)
				if err != nil {
					return
				}
				authFrames.Add(1)
				payload, _ := bson.Marshal(server.AuthFailResponse{Reason: uint8(reason)})
				_ = transport.WriteFrame(conn, transport.NewFrameWithID(transport.OpAuthFail, frame.RequestID, payload))
			}(conn)
		}
	}()
	return listener.Addr().String(), authFrames
}

// TestARefusedLoginEndsTheCLIsLogin: §6.1's terminal rule on the CLI. The CLI used to turn
// OpAuthFail into an *AuthError before ringclient.Login saw it, so the Login never ended and a
// later connect ran the exchange again with the keys it had cached for the wrong password. The
// refusal still reaches the caller as an *AuthError (exit 7), also on the later connect.
func TestARefusedLoginEndsTheCLIsLogin(t *testing.T) {
	address, authFrames := startCountingRefusalServer(t, transport.AuthFailCredentials)
	var sink strings.Builder
	session := NewCLI(WithAddress(address), WithInsecureTLS(true), WithCredentials("u", "wrong"), WithTerminal(&sink), WithTheme("plain"))

	err := session.Connect()
	var refusal *AuthError
	if !errors.As(err, &refusal) || refusal.Reason != transport.AuthFailCredentials {
		t.Fatalf("first connect returned %v, want an *AuthError for CREDENTIALS", err)
	}
	if got := classify(err).Exit; got != ExitAuth {
		t.Fatalf("first connect exits %d, want %d", got, ExitAuth)
	}
	if got := authFrames.Load(); got != 1 {
		t.Fatalf("first connect sent %d AUTH frames, want 1", got)
	}

	err = session.Connect()
	if !errors.As(err, &refusal) || refusal.Reason != transport.AuthFailCredentials {
		t.Fatalf("a later connect returned %v, want the same *AuthError", err)
	}
	if got := authFrames.Load(); got != 1 {
		t.Fatalf("a later connect sent another AUTH frame (%d in all): the exchange re-ran with cached keys", got)
	}
}
