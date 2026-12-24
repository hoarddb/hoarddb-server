// Package dialtrust is the guard in-tree tools use before sending a login proof.
package dialtrust

import (
	"fmt"
	"net"
	"strings"
)

// Pins splits a fingerprint flag into one pin per cluster member: every member
// generates its own key, so a tool that reads several members passes
// SHA256:<hex>,SHA256:<hex>. Empty entries are dropped.
func Pins(fingerprint string) []string {
	var pins []string
	for _, pin := range strings.Split(fingerprint, ",") {
		if pin = strings.TrimSpace(pin); pin != "" {
			pins = append(pins, pin)
		}
	}
	return pins
}

// Check refuses any address in addrs (comma separated host:port) that is not
// this machine unless fingerprint pins the server's key: with certificate checks
// off, any host that answers would receive the login proof. addrFlag and
// fingerprintFlag are the tool's own flag names, quoted in the message.
func Check(addrFlag, fingerprintFlag, addrs, fingerprint string) error {
	if len(Pins(fingerprint)) > 0 {
		return nil
	}
	host, err := remoteHost(addrFlag, addrs)
	if err != nil {
		return err
	}
	if host != "" {
		// A flag written "name=" takes its value with no space, as in -param fingerprint=SHA256:<hex>.
		sep := " "
		if strings.HasSuffix(fingerprintFlag, "=") {
			sep = ""
		}
		return fmt.Errorf("%s names %s, which is not this machine; pass %s%sSHA256:<hex> (the server prints it when it starts; one per member, comma separated, for several members)", addrFlag, host, fingerprintFlag, sep)
	}
	return nil
}

// ThisMachine is for a tool that starts its own server and has no pin flag: it
// refuses an address that is not this machine.
func ThisMachine(addrFlag, addrs string) error {
	host, err := remoteHost(addrFlag, addrs)
	if err != nil {
		return err
	}
	if host != "" {
		return fmt.Errorf("%s names %s, which is not this machine; this tool starts its own server and logs in to it without checking its certificate, so use a loopback address such as %s 127.0.0.1:7599", addrFlag, host, addrFlag)
	}
	return nil
}

// remoteHost returns the first host in addrs that is not this machine, or "".
func remoteHost(addrFlag, addrs string) (string, error) {
	for _, addr := range strings.Split(addrs, ",") {
		addr = strings.TrimSpace(addr)
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return "", fmt.Errorf("%s %q is not host:port: %w. Pass it as host:port, for example 127.0.0.1:7433", addrFlag, addr, err)
		}
		// ":7433" dials this machine; skipping it keeps a later remote entry visible.
		if host == "" || host == "localhost" {
			continue
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			continue
		}
		return host, nil
	}
	return "", nil
}
