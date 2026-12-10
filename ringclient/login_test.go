package ringclient

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The client half of the login exchange. Each test names the
// mutation it fails under.

func noHandler(*fakeConn, *transport.Frame) {}

// dialLogin dials server as login, closing the client when the test ends.
func dialLogin(t *testing.T, server *fakeServer, login *Login) (*Client, error) {
	t.Helper()
	client, err := Dial(testContext(t), Options{Addr: server.addr(), Login: login, Fingerprint: server.fingerprint})
	if err == nil {
		t.Cleanup(func() { _ = client.Close() })
	}
	return client, err
}

// countDerivations makes every derivation of the test count in the returned counter.
func countDerivations(t *testing.T) *atomic.Int64 {
	t.Helper()
	var count atomic.Int64
	previous := deriveLoginKeys
	deriveLoginKeys = func(pw, salt []byte, p authscram.Params) (authscram.Keys, error) {
		count.Add(1)
		return previous(pw, salt, p)
	}
	t.Cleanup(func() { deriveLoginKeys = previous })
	return &count
}

// TestRingLoginLogsInThroughTheExchange: Dial runs client-first, client-final and checks
// server-final; no frame carries the password.
func TestRingLoginLogsInThroughTheExchange(t *testing.T) {
	server := startFakeServer(t, noHandler)
	if _, err := dialLogin(t, server, NewLogin(fakeUser, fakePassword)); err != nil {
		t.Fatalf("logging in through the exchange: %v", err)
	}
	if server.challenges.Load() != 1 || server.proofs.Load() != 1 {
		t.Fatalf("the server answered %d client-first and read %d client-final, want one of each", server.challenges.Load(), server.proofs.Load())
	}
	if server.passwords.Load() != 0 {
		t.Fatal("an AUTH frame carried the password")
	}
}

// TestRingClientRefusesForgedServerFinal (M6): a server-final that does not check is refused, and
// it ends the login: the next Dial fails with the same error and never reaches the network.
func TestRingClientRefusesForgedServerFinal(t *testing.T) {
	server := startFakeServerAuth(t, fakeAuth{forgeServerFinal: true}, noHandler)
	login := NewLogin(fakeUser, fakePassword)
	_, err := dialLogin(t, server, login)
	if !errors.Is(err, ErrServerProofFailed) {
		t.Fatalf("Dial against a forged server-final: %v, want ErrServerProofFailed", err)
	}
	for _, want := range []string{server.addr(), `"root"`, "could not prove it holds the credential"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal %q does not say %q", err, want)
		}
	}
	requireEndedWithoutDial(t, server, login, ErrServerProofFailed)
}

// TestRingClientRefusesAuthOKWithoutServerFinal (M7): an AUTH_OK that proves nothing is refused.
func TestRingClientRefusesAuthOKWithoutServerFinal(t *testing.T) {
	server := startFakeServerAuth(t, fakeAuth{omitServerFinal: true}, noHandler)
	login := NewLogin(fakeUser, fakePassword)
	_, err := dialLogin(t, server, login)
	if !errors.Is(err, ErrServerProofFailed) || !strings.Contains(err.Error(), "server_final") {
		t.Fatalf("Dial against an AUTH_OK without server_final: %v, want ErrServerProofFailed naming server_final", err)
	}
	requireEndedWithoutDial(t, server, login, ErrServerProofFailed)
}

// TestServerFinalVerifiedBeforeAuthOKFieldsAdopted (M26): nothing of an AUTH_OK is read into the
// client before its server-final checks.
func TestServerFinalVerifiedBeforeAuthOKFieldsAdopted(t *testing.T) {
	var serverKey [authscram.KeyLen]byte
	serverKey[0] = 1
	authMessage := []byte("n=root,r=a,r=ab,s=c2FsdA==,i=3,k=65536,l=4,c=biws,r=ab")
	forged := serverKey
	forged[0] ^= 0xff
	for name, signature := range map[string][authscram.KeyLen]byte{
		"forged":  authscram.ServerSignature(forged, authMessage),
		"genuine": authscram.ServerSignature(serverKey, authMessage),
	} {
		payload, err := bson.Marshal(bson.M{"success": true, "password_min_length": int32(14), "server_final": authscram.EncodeServerFinal(signature)})
		if err != nil {
			t.Fatal(err)
		}
		reply, err := verifiedAuthOK(serverKey, authMessage, payload)
		switch name {
		case "forged":
			if err == nil || reply.PasswordMinLength != 0 {
				t.Fatalf("a forged server-final gave %+v and %v, want an error and nothing adopted", reply, err)
			}
		case "genuine":
			if err != nil || reply.PasswordMinLength != 14 {
				t.Fatalf("a genuine server-final gave %+v and %v, want the minimum 14", reply, err)
			}
		}
	}
}

// TestRingClientRefusesForeignNoncePrefix (M25): a server-first whose nonce does not extend the
// client's is refused before any proof is sent.
func TestRingClientRefusesForeignNoncePrefix(t *testing.T) {
	server := startFakeServerAuth(t, fakeAuth{foreignNonce: true}, noHandler)
	_, err := dialLogin(t, server, NewLogin(fakeUser, fakePassword))
	if err == nil || !strings.Contains(err.Error(), "nonce") {
		t.Fatalf("Dial against a foreign nonce: %v, want a refusal naming the nonce", err)
	}
	if server.proofs.Load() != 0 {
		t.Fatal("the client answered a challenge whose nonce is not its own")
	}
}

// TestRingClientRefusesChallengeOutsideWindow (M18): a challenge outside the credential window is
// refused before Argon2id runs and before any proof is sent.
func TestRingClientRefusesChallengeOutsideWindow(t *testing.T) {
	derivations := countDerivations(t)
	for name, params := range map[string]authscram.Params{
		"a gigabyte":       {Iterations: 3, MemoryKiB: 1 << 20, Parallelism: 4},
		"a hundred passes": {Iterations: 100, MemoryKiB: 65536, Parallelism: 4},
		"no lanes":         {Iterations: 3, MemoryKiB: 65536, Parallelism: 0},
	} {
		server := startFakeServerAuth(t, fakeAuth{params: &params}, noHandler)
		_, err := dialLogin(t, server, NewLogin(fakeUser, fakePassword))
		if err == nil || !strings.Contains(err.Error(), "window") {
			t.Fatalf("%s: Dial = %v, want a refusal naming the window", name, err)
		}
		if server.proofs.Load() != 0 {
			t.Fatalf("%s: the client answered a challenge outside the window", name)
		}
	}
	if derivations.Load() != 0 {
		t.Fatalf("%d derivations ran at a work factor outside the window", derivations.Load())
	}
}

// TestRingLoginDerivesOncePerProcess (M17): one Login dialled many times at once, to three nodes,
// runs one derivation.
func TestRingLoginDerivesOncePerProcess(t *testing.T) {
	derivations := countDerivations(t)
	login := NewLogin(fakeUser, fakePassword)
	servers := []*fakeServer{startFakeServer(t, noHandler), startFakeServer(t, noHandler), startFakeServer(t, noHandler)}
	var wait sync.WaitGroup
	failures := make(chan error, 24)
	for i := range 24 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			server := servers[i%len(servers)]
			client, err := Dial(testContext(t), Options{Addr: server.addr(), Login: login, Fingerprint: server.fingerprint})
			if err != nil {
				failures <- err
				return
			}
			_ = client.Close()
		}()
	}
	wait.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("a dial of the shared login failed: %v", err)
	}
	if derivations.Load() != 1 {
		t.Fatalf("24 dials of one login to three nodes ran %d derivations, want 1", derivations.Load())
	}
}

// TestRingLoginWipesPasswordAfterDerivation (M16): once the keys are derived the login holds no
// copy of the password: its bytes are zeroed and dropped.
func TestRingLoginWipesPasswordAfterDerivation(t *testing.T) {
	login := NewLogin(fakeUser, fakePassword)
	held := login.password
	if _, err := dialLogin(t, honestServer(t), login); err != nil {
		t.Fatal(err)
	}
	if login.password != nil {
		t.Fatal("the login still holds the password after deriving")
	}
	for i, b := range held {
		if b != 0 {
			t.Fatalf("byte %d of the password was not zeroed", i)
		}
	}
}

func honestServer(t *testing.T) *fakeServer { return startFakeServer(t, noHandler) }

// laggingServer holds the fake account at another salt: a node that has not applied the latest
// USER_ALTER, or one that has, seen by a login that derived before it.
func laggingServer(t *testing.T) *fakeServer {
	t.Helper()
	credential := newFakeCredential(t, fakePassword, []byte("an-older-salt-16"))
	return startFakeServerAuth(t, fakeAuth{credential: &credential}, noHandler)
}

// stepClock is a clock a test moves by hand.
type stepClock struct {
	lock sync.Mutex
	now  time.Time
}

func (c *stepClock) read() time.Time {
	c.lock.Lock()
	defer c.lock.Unlock()
	return c.now
}

func (c *stepClock) advance(d time.Duration) {
	c.lock.Lock()
	c.now = c.now.Add(d)
	c.lock.Unlock()
}

func withClock(login *Login) *stepClock {
	clock := &stepClock{now: time.Unix(1_800_000_000, 0)}
	login.now = clock.read
	return clock
}

// TestLaggingNodeSaltDoesNotEndSession (M27): a node that challenges with another salt than the
// one the login derived at fails that dial only, without a derivation, inside the grace.
func TestLaggingNodeSaltDoesNotEndSession(t *testing.T) {
	derivations := countDerivations(t)
	login := NewLogin(fakeUser, fakePassword)
	clock := withClock(login)
	current, lagging := honestServer(t), laggingServer(t)
	if _, err := dialLogin(t, current, login); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		_, err := dialLogin(t, lagging, login)
		if err == nil || errors.Is(err, ErrPasswordChanged) {
			t.Fatalf("a lagging node inside the grace: %v, want a retryable refusal of that dial", err)
		}
		if lagging.proofs.Load() != 0 {
			t.Fatal("the client sent a proof to a node whose salt is not the one it derived at")
		}
		clock.advance(time.Second)
	}
	if _, err := dialLogin(t, current, login); err != nil {
		t.Fatalf("the up-to-date node after a lagging one: %v", err)
	}
	if derivations.Load() != 1 {
		t.Fatalf("%d derivations, want 1: a lagging node costs a redial, never an Argon2", derivations.Load())
	}
}

// TestSaltMismatchAfterGraceEndsWithPasswordChanged (M27): the same foreign salt seen again after
// five seconds, or from a second node, ends the login with ErrPasswordChanged.
func TestSaltMismatchAfterGraceEndsWithPasswordChanged(t *testing.T) {
	t.Run("after the grace", func(t *testing.T) {
		login := NewLogin(fakeUser, fakePassword)
		clock := withClock(login)
		if _, err := dialLogin(t, honestServer(t), login); err != nil {
			t.Fatal(err)
		}
		changed := laggingServer(t)
		if _, err := dialLogin(t, changed, login); err == nil || errors.Is(err, ErrPasswordChanged) {
			t.Fatalf("first sighting: %v, want a retryable refusal", err)
		}
		clock.advance(4900 * time.Millisecond)
		if _, err := dialLogin(t, changed, login); err == nil || errors.Is(err, ErrPasswordChanged) {
			t.Fatalf("inside the grace: %v, want a retryable refusal", err)
		}
		clock.advance(100 * time.Millisecond)
		_, err := dialLogin(t, changed, login)
		if !errors.Is(err, ErrPasswordChanged) {
			t.Fatalf("five seconds after the first sighting: %v, want ErrPasswordChanged", err)
		}
		if !strings.Contains(err.Error(), `the password for user "root" changed; reconnect with the new password`) {
			t.Fatalf("the refusal %q does not carry the spec's text", err)
		}
		requireEndedWithoutDial(t, changed, login, ErrPasswordChanged)
	})
	t.Run("from a second node", func(t *testing.T) {
		login := NewLogin(fakeUser, fakePassword)
		withClock(login)
		if _, err := dialLogin(t, honestServer(t), login); err != nil {
			t.Fatal(err)
		}
		changedCredential := newFakeCredential(t, fakePassword, []byte("an-older-salt-16"))
		first := startFakeServerAuth(t, fakeAuth{credential: &changedCredential}, noHandler)
		second := startFakeServerAuth(t, fakeAuth{credential: &changedCredential}, noHandler)
		if _, err := dialLogin(t, first, login); err == nil || errors.Is(err, ErrPasswordChanged) {
			t.Fatalf("first node: %v, want a retryable refusal", err)
		}
		if _, err := dialLogin(t, second, login); !errors.Is(err, ErrPasswordChanged) {
			t.Fatalf("a second node with the same foreign salt: %v, want ErrPasswordChanged", err)
		}
	})
}

// requireEndedWithoutDial: after the login ended with want, ten more dials fail with it at once,
// and none of them opens a connection.
func requireEndedWithoutDial(t *testing.T, server *fakeServer, login *Login, want error) {
	t.Helper()
	before := server.accepted.Load()
	for range 10 {
		if _, err := dialLogin(t, server, login); !errors.Is(err, want) {
			t.Fatalf("a dial after the login ended: %v, want %v", err, want)
		}
	}
	if got := server.accepted.Load(); got != before {
		t.Fatalf("an ended login opened %d more connections, want none", got-before)
	}
}

// TestEndedSessionFailsEveryDialWithoutRoundTrip: a wrong password ends the login; every later dial
// returns the same refusal without a connection.
func TestEndedSessionFailsEveryDialWithoutRoundTrip(t *testing.T) {
	server := honestServer(t)
	login := NewLogin(fakeUser, "not-the-password")
	_, err := dialLogin(t, server, login)
	if err == nil || !strings.Contains(err.Error(), "invalid username or password") {
		t.Fatalf("a wrong password: %v, want the server's CREDENTIALS text", err)
	}
	requireEndedWithoutDial(t, server, login, ErrLoginEnded)
}

// TestRingLoginRefusalEndsOrHoldsTheSession: CREDENTIALS, EXCHANGE and PROTOCOL_MISMATCH end the
// login (§6.1); RATE_LIMITED and INTERNAL fail that dial only.
func TestRingLoginRefusalEndsOrHoldsTheSession(t *testing.T) {
	for _, test := range []struct {
		name string
		auth fakeAuth
		ends bool
	}{
		{"credentials at the proof", fakeAuth{refuseProof: transport.AuthFailCredentials}, true},
		{"exchange at client-first", fakeAuth{refuseFirst: transport.AuthFailExchange}, true},
		{"exchange at the proof", fakeAuth{refuseProof: transport.AuthFailExchange}, true},
		{"protocol mismatch", fakeAuth{refuseFirst: transport.AuthFailProtocolMismatch}, true},
		{"rate limited", fakeAuth{refuseFirst: transport.AuthFailRateLimited}, false},
		{"internal", fakeAuth{refuseFirst: transport.AuthFailInternal}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := startFakeServerAuth(t, test.auth, noHandler)
			login := NewLogin(fakeUser, fakePassword)
			if _, err := dialLogin(t, server, login); err == nil {
				t.Fatal("the refused login succeeded")
			}
			before := server.accepted.Load()
			_, err := dialLogin(t, server, login)
			reached := server.accepted.Load() > before
			switch {
			case test.ends && (reached || !errors.Is(err, ErrLoginEnded)):
				t.Fatalf("after the refusal a dial reached the server (%v) or did not report the ended login: %v", reached, err)
			case !test.ends && !reached:
				t.Fatalf("a refusal that holds off ended the login: %v", err)
			}
		})
	}
}
