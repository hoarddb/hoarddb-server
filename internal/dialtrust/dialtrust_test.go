package dialtrust

import (
	"strings"
	"testing"
)

func TestRemoteAddressNeedsPinnedKey(t *testing.T) {
	err := Check("-addr", "-fingerprint", "127.0.0.1:7433,db.example:7433", "")
	if err == nil {
		t.Fatalf("a remote address with no fingerprint must be refused")
	}
	for _, want := range []string{"-addr", "db.example", "-fingerprint SHA256:<hex>"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if err := Check("-addr", "-fingerprint", "db.example:7433", "SHA256:abcd"); err != nil {
		t.Errorf("a pinned remote address must be accepted: %v", err)
	}
	for _, local := range []string{"127.0.0.1:7433", "localhost:7433", "[::1]:7433", "127.0.0.1:1,localhost:2"} {
		if err := Check("-addr", "-fingerprint", local, ""); err != nil {
			t.Errorf("loopback %s must be accepted without a pin: %v", local, err)
		}
	}
	if err := Check("-addr", "-fingerprint", "nocolon", ""); err == nil || !strings.Contains(err.Error(), "host:port") {
		t.Errorf("a malformed address must say how to write it: %v", err)
	}
}

func TestPinsSplitsOnePinPerMember(t *testing.T) {
	got := Pins(" SHA256:aa, SHA256:bb ,,SHA256:cc")
	want := []string{"SHA256:aa", "SHA256:bb", "SHA256:cc"}
	if len(got) != len(want) {
		t.Fatalf("Pins = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("Pins[%d] = %q, want %q", i, got[i], want[i])
		}
	}
	if len(Pins("")) != 0 {
		t.Errorf("an empty fingerprint is no pin")
	}
}

func TestThisMachineRefusesARemoteBindAddress(t *testing.T) {
	err := ThisMachine("-addr", "db.example:7599")
	if err == nil || !strings.Contains(err.Error(), "127.0.0.1:") {
		t.Fatalf("a remote address must be refused with a loopback example: %v", err)
	}
	if err := ThisMachine("-addr", "127.0.0.1:7599"); err != nil {
		t.Errorf("loopback must be accepted: %v", err)
	}
}

// A flag written "name=" must be quoted without a space before its value, or the copied
// command passes an empty fingerprint and a stray argument.
func TestAuditFix68EqualsFlagHasNoSpaceBeforeTheValue(t *testing.T) {
	err := Check("-uri", "-param fingerprint=", "db.example:7433", "")
	if err == nil {
		t.Fatal("a remote address without a pin must be refused")
	}
	if !strings.Contains(err.Error(), "-param fingerprint=SHA256:<hex>") {
		t.Errorf("the quoted fix must read -param fingerprint=SHA256:<hex>: %v", err)
	}
}

func TestEmptyHostEntryDoesNotHideALaterRemoteHost(t *testing.T) {
	if err := Check("-addr", "-fingerprint", ":7433,db.example:7433", ""); err == nil || !strings.Contains(err.Error(), "db.example") {
		t.Fatalf("Check with an empty-host entry first must still refuse db.example, got %v", err)
	}
	if err := ThisMachine("-addr", ":7433,db.example:7433"); err == nil || !strings.Contains(err.Error(), "db.example") {
		t.Fatalf("ThisMachine with an empty-host entry first must still refuse db.example, got %v", err)
	}
	if err := Check("-addr", "-fingerprint", ":7433", ""); err != nil {
		t.Fatalf("an address with no host means this machine, got %v", err)
	}
}
