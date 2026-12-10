package transport

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

// TestCloseFromReachesAConnectionStillBeingAdmitted: [a removal lands while the admission of a
// connection the removed member opened is running: the admission passes on the state from before
// it, and the connection must still be closed, so it is named for the member before admit runs].
// BREAK: record the connection after admit returns.
func TestCloseFromReachesAConnectionStillBeingAdmitted(t *testing.T) {
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var open sync.Once
	letGo := func() { open.Do(func() { close(release) }) }
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := ServeChannel(ln, ChannelControl, func(Handshake) error {
		entered <- struct{}{}
		<-release
		return nil
	}, func(context.Context, Handshake, Message) (*Message, error) {
		reply := Message{Env: Envelope{Version: EnvelopeVersion, Kind: KindProbeReply}, Body: make([]byte, 17)}
		return &reply, nil
	})
	t.Cleanup(func() { _ = server.Close() })
	t.Cleanup(letGo) // a failing run must not leave the admission blocked, or Close waits for it
	client := NewChannelClient(server.Addr().String(), ChannelControl, testHello("gone"))
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.Call(ctx, Message{Env: Envelope{Version: EnvelopeVersion, Kind: KindProbe}, Body: make([]byte, 8)})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the admission never ran")
	}
	if got := server.CloseFrom("gone"); got != 1 {
		t.Fatalf("CloseFrom closed %d connections while the admission ran, want 1", got)
	}
	letGo()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the call of a connection closed during its admission was answered")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call did not end")
	}
}
