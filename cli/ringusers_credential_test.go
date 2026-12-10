package cli

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"testing"
	"testing/cryptotest"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// credentialStub is a TLS ring server that accepts any login, records the decoded RING_ADMIN
// create_user and alter_user requests, answers them with revision 1, and refuses every other frame,
// so a frame the driver sends on its own (a topology poll) cannot hang the test. It lets a test
// read the credential the driver's own derivation put on the wire.
type credentialStub struct {
	mu        sync.Mutex
	requests  []wire.RingAdminRequest
	loginKeys authscram.Keys
}

func (s *credentialStub) recorded() []wire.RingAdminRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]wire.RingAdminRequest(nil), s.requests...)
}

// startCredentialStub starts the stub and returns it with a driver client dialled to it.
func startCredentialStub(t *testing.T) (*credentialStub, *ring.Client) {
	t.Helper()
	tlsConfig, _, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", tlsConfig)
	if err != nil {
		t.Fatal(err)
	}
	stub := &credentialStub{loginKeys: stubKeysFor(t, "pw")}
	var connections sync.WaitGroup
	var open sync.Map
	connections.Add(1)
	go func() {
		defer connections.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			open.Store(conn, struct{}{})
			connections.Add(1)
			go func() {
				defer connections.Done()
				defer func() { _ = conn.Close() }()
				stub.serve(t, conn)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		open.Range(func(conn, _ any) bool { _ = conn.(net.Conn).Close(); return true })
		connections.Wait()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	client, err := ring.Dial(ctx, ring.Options{Addr: listener.Addr().String(), User: "root", Password: "pw", Insecure: true})
	if err != nil {
		t.Fatalf("the driver could not dial the credential stub: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return stub, client
}

func (s *credentialStub) serve(t *testing.T, conn net.Conn) {
	reader := bufio.NewReader(conn)
	login := &stubLogin{keys: s.loginKeys}
	for {
		frame, err := transport.DecodeFrame(reader)
		if err != nil {
			return
		}
		if handled, err := login.answer(conn, frame); handled {
			if err != nil {
				return
			}
			continue
		}
		if frame.Opcode == transport.OpRingAdmin {
			request, err := wire.DecodeRingAdmin(frame.Payload)
			if err == nil && (request.Cmd == wire.AdminCreateUser || request.Cmd == wire.AdminAlterUser) {
				s.mu.Lock()
				s.requests = append(s.requests, request)
				s.mu.Unlock()
				payload, err := wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: request.Cmd, Users: &wire.RingAdminUsers{Name: request.User.Name, Revision: 1, Result: "done"}})
				if err != nil {
					t.Error(err)
					return
				}
				if err := transport.WriteFrame(conn, transport.NewFrameWithID(transport.OpRingReply, frame.RequestID, payload)); err != nil {
					return
				}
				continue
			}
		}
		payload, err := wire.EncodeRingError(wire.RingError{Code: cluster.CodeUnavailable, Message: fmt.Sprintf("the credential stub answers only create_user and alter_user, not opcode %v", frame.Opcode)})
		if err != nil {
			t.Error(err)
			return
		}
		if err := transport.WriteFrame(conn, transport.NewFrameWithID(transport.OpError, frame.RequestID, payload)); err != nil {
			return
		}
	}
}

// checkDefaultCredential asserts the credential is what the server derives by default, and that
// its StoredKey and ServerKey are the keys of password at those factors, recomputed here with
// authscram, never the Argon2id output they come from.
func checkDefaultCredential(t *testing.T, label, password string, credential *wire.RingUserCredential) {
	t.Helper()
	if credential == nil {
		t.Fatalf("%s: the request carries no credential", label)
	}
	defaults := server.DefaultArgon2Params()
	if credential.Algo != wire.RingCredentialAlgo {
		t.Errorf("%s: algo %q, want %q", label, credential.Algo, wire.RingCredentialAlgo)
	}
	if credential.Memory != int64(defaults.Memory) || credential.Iterations != int64(defaults.Iterations) || credential.Parallelism != int32(defaults.Parallelism) {
		t.Errorf("%s: memory %d KiB, %d passes, %d lanes; the server's default is %d KiB, %d passes, %d lanes",
			label, credential.Memory, credential.Iterations, credential.Parallelism, defaults.Memory, defaults.Iterations, defaults.Parallelism)
	}
	if len(credential.Salt) != defaults.SaltLen || len(credential.StoredKey) != defaults.HashLen || len(credential.ServerKey) != defaults.HashLen {
		t.Errorf("%s: salt %d bytes, stored_key %d bytes, server_key %d bytes; want %d, %d and %d", label, len(credential.Salt),
			len(credential.StoredKey), len(credential.ServerKey), defaults.SaltLen, defaults.HashLen, defaults.HashLen)
	}
	want, err := authscram.Derive([]byte(password), credential.Salt, authscram.Params{Iterations: defaults.Iterations, MemoryKiB: defaults.Memory, Parallelism: defaults.Parallelism})
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	if !bytes.Equal(credential.StoredKey, want.StoredKey[:]) || !bytes.Equal(credential.ServerKey, want.ServerKey[:]) {
		t.Errorf("%s: the keys are not the keys of the password at the server's default factors", label)
	}
}

// TestTheDriverDerivesTheServersDefaultCredential: the user statements hand the new password to
// the driver's CreateUser and AlterUser. What they put on the wire is the server's default work
// factor, Argon2id, with a hash recomputed independently here, and a fresh salt for every create.
// The server accepts a credential anywhere in its window, so a lane count or factor that drifted
// inside it would pass every login: only this equality sees it.
func TestTheDriverDerivesTheServersDefaultCredential(t *testing.T) {
	stub, client := startCredentialStub(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	passwords := []string{"ada-s3cret-password", "pässwörd-ünïcode-密码", "x"}
	for _, password := range passwords {
		if _, err := client.CreateUser(ctx, "ada", password, []ring.UserGrant{{Role: "reader", DB: "app"}}, 0); err != nil {
			t.Fatalf("create with %q: %v", password, err)
		}
	}
	const altered = "a-new-password-for-ada"
	if _, err := client.AlterUser(ctx, "ada", ring.UserChange{Password: ptrTo(altered)}); err != nil {
		t.Fatalf("alter: %v", err)
	}
	requests := stub.recorded()
	if len(requests) != len(passwords)+1 {
		t.Fatalf("the stub recorded %d user changes, want %d", len(requests), len(passwords)+1)
	}
	for i, password := range passwords {
		if requests[i].Cmd != wire.AdminCreateUser {
			t.Fatalf("request %d is %s, want create_user", i, requests[i].Cmd)
		}
		checkDefaultCredential(t, fmt.Sprintf("create with %q", password), password, requests[i].User.Credential)
	}
	checkDefaultCredential(t, "alter", altered, requests[len(passwords)].User.Credential)

	for _, seed := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			cryptotest.SetGlobalRandom(t, seed)
			seeded, seededClient := startCredentialStub(t)
			for range 2 {
				if _, err := seededClient.CreateUser(ctx, "bob", "same-password-twice", nil, 0); err != nil {
					t.Fatal(err)
				}
			}
			twice := seeded.recorded()
			if len(twice) != 2 {
				t.Fatalf("recorded %d creates, want 2", len(twice))
			}
			if bytes.Equal(twice[0].User.Credential.Salt, twice[1].User.Credential.Salt) {
				t.Fatal("two creates of one password sent the same salt: the salt must be drawn per credential")
			}
		})
	}
}

func ptrTo[T any](v T) *T { return &v }
