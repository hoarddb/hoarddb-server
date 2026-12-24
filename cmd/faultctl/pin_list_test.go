package main

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
)

// TestBug1293FaultctlPinList: the refusal text tells the operator to pass one pin per member, comma separated,
// so the dial must read the list as several pins and get as far as the network.
func TestBug1293FaultctlPinList(t *testing.T) {
	t.Setenv("FAULTCTL_PASSWORD", "pw")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	pins := "SHA256:" + strings.Repeat("1", 64) + ",SHA256:" + strings.Repeat("2", 64)
	config, err := parseLoadFlags("write", []string{"--addr", addr, "--fingerprint", pins})
	if err != nil {
		t.Fatalf("parsing a pin list: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), config.timeout)
	defer cancel()
	client, err := config.dial(ctx)
	if err == nil {
		t.Fatalf("dialled a closed port: %v", client.Close())
	}
	var netErr net.Error
	if !errors.As(err, &netErr) {
		t.Fatalf("a comma separated pin list must reach the network, got: %v", err)
	}
}
