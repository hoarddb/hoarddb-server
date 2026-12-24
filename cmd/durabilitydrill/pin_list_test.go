package main

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

// TestBug1293DrillPinList: the drill's refusal asks for one pin per member, comma separated.
func TestBug1293DrillPinList(t *testing.T) {
	t.Setenv("DURABILITY_DRILL_PASSWORD", "pw")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	pins := "SHA256:" + strings.Repeat("1", 64) + ",SHA256:" + strings.Repeat("2", 64)
	node := target{addr: addr, fingerprint: pins, timeout: 5 * time.Second}
	if err := node.validate("ready"); err != nil {
		t.Fatalf("validating a pin list: %v", err)
	}
	client, err := node.dial(context.Background())
	if err == nil {
		t.Fatalf("dialled a closed port: %v", client.Close())
	}
	var netErr net.Error
	if !errors.As(err, &netErr) {
		t.Fatalf("a comma separated pin list must reach the network, got: %v", err)
	}
}
