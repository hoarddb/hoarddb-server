package transport

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"
)

// TestAuditFix04BOneAddressCannotFillAChannelServer: connections from one address that have not
// identified themselves hold only that address's share of the channel server, so the next from
// the same address is closed at once and a member from another address is still served.
func TestAuditFix04BOneAddressCannotFillAChannelServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := ServeChannelWithLimits(ln, ChannelData, nil, func(context.Context, Handshake, Message) (*Message, error) {
		return &Message{Env: Envelope{Version: EnvelopeVersion, Kind: 0x03}}, nil
	}, ChannelLimits{MaxConns: 8})
	t.Cleanup(func() { _ = server.Close() })
	dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP("127.0.0.2")}}
	silent := func() net.Conn {
		conn, err := dialer.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Skipf("cannot bind a second loopback address: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	for range 2 {
		silent()
	}
	time.Sleep(200 * time.Millisecond)
	extra := silent()
	_ = extra.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := extra.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("a third silent connection from one address was held, not closed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client := NewChannelClient(ln.Addr().String(), ChannelData, muxTestHello("n9"))
	t.Cleanup(func() { _ = client.Close() })
	if _, err := client.Call(ctx, Message{Env: Envelope{Version: EnvelopeVersion, Kind: 0x03}}); err != nil {
		t.Fatalf("a member from another address was not served while one address sent nothing: %v", err)
	}
}
