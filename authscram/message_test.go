package authscram_test

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/authscram"
)

// A c-nonce and an s-nonce of the drivers' shape: 24 random bytes as standard base64, 32 characters.
const (
	testClientNonce = "Y2xpZW50LW5vbmNlLTI0LWJ5dGVzLi4u"
	testServerNonce = "c2VydmVyLW5vbmNlLTI0LWJ5dGVzLi4u"
)

// TestSaslnameEscaping: ',' is "=2C" and '=' is "=3D", upper case only, so decoding then encoding is the
// identity; any other '=' sequence is refused (review F9).
func TestSaslnameEscaping(t *testing.T) {
	for _, pair := range []struct{ name, escaped string }{
		{"ada", "ada"},
		{"a,b", "a=2Cb"},
		{"a=b", "a=3Db"},
		{",=,", "=2C=3D=2C"},
		{"ünïcode", "ünïcode"},
	} {
		if got := authscram.EscapeSaslname(pair.name); got != pair.escaped {
			t.Errorf("EscapeSaslname(%q) is %q, want %q", pair.name, got, pair.escaped)
		}
		got, err := authscram.UnescapeSaslname(pair.escaped)
		if err != nil {
			t.Errorf("UnescapeSaslname(%q): %v", pair.escaped, err)
			continue
		}
		if got != pair.name {
			t.Errorf("UnescapeSaslname(%q) is %q, want %q", pair.escaped, got, pair.name)
		}
	}
	for _, refused := range []string{
		"a=2cb", "a=3db", "a=b", "a=", "=", "=41", "=2", "a,b", "",
		strings.Repeat("x", 1022), "bad\x00name", "bad\x7fname", "\xff\xfe",
	} {
		if got, err := authscram.UnescapeSaslname(refused); err == nil {
			t.Errorf("UnescapeSaslname(%q) accepted it as %q", refused, got)
		} else if !errors.Is(err, authscram.ErrGrammar) {
			t.Errorf("UnescapeSaslname(%q): %v does not wrap ErrGrammar", refused, err)
		}
	}
	longest := strings.Repeat(",", 1021)
	escaped := authscram.EscapeSaslname(longest)
	if got, err := authscram.UnescapeSaslname(escaped); err != nil || got != longest {
		t.Errorf("a 1,021-byte name of commas did not round-trip: %v", err)
	}
}

// TestClientFirstGrammar: client-first is exactly "n,,n=<saslname>,r=<c-nonce>", and Bare is the received
// bytes after the GS2 header, not a re-encoding.
func TestClientFirstGrammar(t *testing.T) {
	message, err := authscram.EncodeClientFirst("a,b=c", testClientNonce)
	if err != nil {
		t.Fatal(err)
	}
	if want := "n,,n=a=2Cb=3Dc,r=" + testClientNonce; message != want {
		t.Fatalf("client-first is %q, want %q", message, want)
	}
	received := []byte(message)
	parsed, err := authscram.ParseClientFirst(received)
	if err != nil {
		t.Fatalf("ParseClientFirst refused its own encoding: %v", err)
	}
	if parsed.Username != "a,b=c" || parsed.Nonce != testClientNonce {
		t.Errorf("parsed %q / %q", parsed.Username, parsed.Nonce)
	}
	if !bytes.Equal(parsed.Bare, received[3:]) {
		t.Errorf("Bare is %q, want the received bytes %q", parsed.Bare, received[3:])
	}
	nonce64 := strings.Repeat("N", 64)
	if _, err := authscram.ParseClientFirst([]byte("n,,n=ada,r=" + nonce64)); err != nil {
		t.Errorf("a 64-character c-nonce was refused: %v", err)
	}
	for _, refused := range []string{
		"",
		"n=ada,r=" + testClientNonce,
		"y,,n=ada,r=" + testClientNonce,
		"p=tls-server-end-point,,n=ada,r=" + testClientNonce,
		"n,a=root,n=ada,r=" + testClientNonce,
		"n,,r=" + testClientNonce + ",n=ada",
		"n,,n=ada",
		"n,,n=ada,r=" + testClientNonce + ",x=1",
		"n,,m=ext,n=ada,r=" + testClientNonce,
		"n,,n=,r=" + testClientNonce,
		"n,,n=a=2cb,r=" + testClientNonce,
		"n,,n=ada,r=" + testClientNonce[:23],
		"n,,n=ada,r=" + strings.Repeat("N", 65),
		"n,,n=ada,r=" + testClientNonce[:31] + " ",
		"n,,n=ada,r=" + testClientNonce[:31] + "\x01",
		"n,,n=ada,r=" + testClientNonce + ",",
		"n,,n=ada,r=",
	} {
		if _, err := authscram.ParseClientFirst([]byte(refused)); err == nil {
			t.Errorf("ParseClientFirst accepted %q", refused)
		} else if !errors.Is(err, authscram.ErrGrammar) {
			t.Errorf("ParseClientFirst(%q): %v does not wrap ErrGrammar", refused, err)
		}
	}
	if _, err := authscram.EncodeClientFirst("ada", "short"); err == nil {
		t.Error("EncodeClientFirst accepted a 5-character nonce")
	}
	if _, err := authscram.EncodeClientFirst("", testClientNonce); err == nil {
		t.Error("EncodeClientFirst accepted an empty username")
	}
}

// TestServerFirstGrammar: server-first is exactly "r=,s=,i=,k=,l=" in that order, its nonce starts with the
// client's own c-nonce and adds at least 24 characters, its salt is canonical base64, its numbers canonical
// decimal, and the work factor and salt length lie in the window (kills M25 and M18 at the codec).
func TestServerFirstGrammar(t *testing.T) {
	salt := bytes.Repeat([]byte{0x42}, 16)
	combined := testClientNonce + testServerNonce
	message := authscram.EncodeServerFirst(combined, salt, defaultParams)
	want := "r=" + combined + ",s=" + base64.StdEncoding.EncodeToString(salt) + ",i=3,k=65536,l=4"
	if message != want {
		t.Fatalf("server-first is %q, want %q", message, want)
	}
	parsed, err := authscram.ParseServerFirst([]byte(message), testClientNonce)
	if err != nil {
		t.Fatalf("ParseServerFirst refused its own encoding: %v", err)
	}
	if parsed.Nonce != combined || !bytes.Equal(parsed.Salt, salt) || parsed.Params != defaultParams {
		t.Errorf("parsed %+v", parsed)
	}
	saltText := base64.StdEncoding.EncodeToString(salt)
	build := func(nonce, saltField, i, k, l string) string {
		return "r=" + nonce + ",s=" + saltField + ",i=" + i + ",k=" + k + ",l=" + l
	}
	for _, refused := range []struct{ name, message string }{
		{"a foreign nonce", build("X"+combined[1:], saltText, "3", "65536", "4")},
		{"the client nonce alone", build(testClientNonce, saltText, "3", "65536", "4")},
		{"a 23-character s-nonce", build(testClientNonce+testServerNonce[:23], saltText, "3", "65536", "4")},
		{"a space in the s-nonce", build(testClientNonce+testServerNonce[:31]+" ", saltText, "3", "65536", "4")},
		{"attributes out of order", "s=" + saltText + ",r=" + combined + ",i=3,k=65536,l=4"},
		{"no l", "r=" + combined + ",s=" + saltText + ",i=3,k=65536"},
		{"an extra attribute", build(combined, saltText, "3", "65536", "4") + ",x=1"},
		{"m in place of k", "r=" + combined + ",s=" + saltText + ",i=3,m=65536,l=4"},
		{"an empty salt", build(combined, "", "3", "65536", "4")},
		{"unpadded base64", build(combined, strings.TrimRight(saltText, "="), "3", "65536", "4")},
		{"non-zero padding bits", build(combined, saltText[:21]+"R==", "3", "65536", "4")},
		{"a newline in the salt", build(combined, saltText[:10]+"\n"+saltText[10:], "3", "65536", "4")},
		{"URL base64", build(combined, base64.URLEncoding.EncodeToString(bytes.Repeat([]byte{0xfb}, 16)), "3", "65536", "4")},
		{"a 15-byte salt", build(combined, base64.StdEncoding.EncodeToString(salt[:15]), "3", "65536", "4")},
		{"a 65-byte salt", build(combined, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 65)), "3", "65536", "4")},
		{"two passes", build(combined, saltText, "2", "65536", "4")},
		{"seven passes", build(combined, saltText, "7", "65536", "4")},
		{"64 MiB less 1 KiB", build(combined, saltText, "3", "65535", "4")},
		{"128 MiB plus 1 KiB", build(combined, saltText, "3", "131073", "4")},
		{"4 GiB", build(combined, saltText, "3", "4194304", "4")},
		{"no lanes", build(combined, saltText, "3", "65536", "0")},
		{"17 lanes", build(combined, saltText, "3", "65536", "17")},
		{"256 lanes", build(combined, saltText, "3", "65536", "256")},
		{"a leading zero", build(combined, saltText, "03", "65536", "4")},
		{"a plus sign", build(combined, saltText, "+3", "65536", "4")},
		{"an empty number", build(combined, saltText, "", "65536", "4")},
		{"a number past uint32", build(combined, saltText, "3", "4294967296", "4")},
		{"an error attribute", "e=other-error"},
	} {
		if _, err := authscram.ParseServerFirst([]byte(refused.message), testClientNonce); err == nil {
			t.Errorf("ParseServerFirst accepted %s: %q", refused.name, refused.message)
		} else if !errors.Is(err, authscram.ErrGrammar) {
			t.Errorf("ParseServerFirst, %s: %v does not wrap ErrGrammar", refused.name, err)
		}
	}
}

// TestClientFinalGrammar: client-final is exactly "c=biws,r=<nonce>,p=<base64 of 32 bytes>"; any other channel
// binding value is refused (kills M19).
func TestClientFinalGrammar(t *testing.T) {
	combined := testClientNonce + testServerNonce
	var proof [authscram.KeyLen]byte
	for i := range proof {
		proof[i] = byte(i * 7)
	}
	message := authscram.EncodeClientFinal(combined, proof)
	parsed, err := authscram.ParseClientFinal([]byte(message))
	if err != nil {
		t.Fatalf("ParseClientFinal refused its own encoding: %v", err)
	}
	if parsed.Nonce != combined || parsed.Proof != proof {
		t.Errorf("parsed %+v", parsed)
	}
	proofText := base64.StdEncoding.EncodeToString(proof[:])
	for _, refused := range []struct{ name, message string }{
		{"channel binding y", "c=eSws,r=" + combined + ",p=" + proofText},
		{"channel binding p", "c=cD10bHMtc2VydmVyLWVuZC1wb2ludCws,r=" + combined + ",p=" + proofText},
		{"no c", "r=" + combined + ",p=" + proofText},
		{"no p", "c=biws,r=" + combined},
		{"an extension before p", "c=biws,r=" + combined + ",x=1,p=" + proofText},
		{"an attribute after p", "c=biws,r=" + combined + ",p=" + proofText + ",x=1"},
		{"order changed", "r=" + combined + ",c=biws,p=" + proofText},
		{"an empty nonce", "c=biws,r=,p=" + proofText},
		{"a control character in the nonce", "c=biws,r=" + combined + "\x01,p=" + proofText},
		{"a 31-byte proof", "c=biws,r=" + combined + ",p=" + base64.StdEncoding.EncodeToString(proof[:31])},
		{"a 33-byte proof", "c=biws,r=" + combined + ",p=" + base64.StdEncoding.EncodeToString(append(proof[:], 0))},
		{"an unpadded proof", "c=biws,r=" + combined + ",p=" + strings.TrimRight(proofText, "=")},
		{"non-zero padding bits", "c=biws,r=" + combined + ",p=" + proofText[:42] + "B="},
		{"an empty message", ""},
	} {
		if _, err := authscram.ParseClientFinal([]byte(refused.message)); err == nil {
			t.Errorf("ParseClientFinal accepted %s: %q", refused.name, refused.message)
		} else if !errors.Is(err, authscram.ErrGrammar) {
			t.Errorf("ParseClientFinal, %s: %v does not wrap ErrGrammar", refused.name, err)
		}
	}
}

// TestServerFinalGrammar: server-final is exactly "v=<base64 of 32 bytes>".
func TestServerFinalGrammar(t *testing.T) {
	var signature [authscram.KeyLen]byte
	signature[0] = 0xEE
	message := authscram.EncodeServerFinal(signature)
	got, err := authscram.ParseServerFinal([]byte(message))
	if err != nil || got != signature {
		t.Fatalf("ParseServerFinal(%q) = %x, %v", message, got, err)
	}
	text := base64.StdEncoding.EncodeToString(signature[:])
	for _, refused := range []string{"", "v=", "e=invalid-proof", "v=" + text + ",x=1", "v=" + base64.StdEncoding.EncodeToString(signature[:31]), "v=" + strings.TrimRight(text, "="), "V=" + text} {
		if _, err := authscram.ParseServerFinal([]byte(refused)); err == nil {
			t.Errorf("ParseServerFinal accepted %q", refused)
		} else if !errors.Is(err, authscram.ErrGrammar) {
			t.Errorf("ParseServerFinal(%q): %v does not wrap ErrGrammar", refused, err)
		}
	}
}

// TestNewNonceShape: a nonce is 24 random bytes as standard base64 (32 characters), a valid c-nonce and a
// valid s-nonce, and two draws differ.
func TestNewNonceShape(t *testing.T) {
	first, err := authscram.NewNonce()
	if err != nil {
		t.Fatal(err)
	}
	second, err := authscram.NewNonce()
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Errorf("two nonces are both %q", first)
	}
	decoded, err := base64.StdEncoding.Strict().DecodeString(first)
	if err != nil || len(first) != 32 || len(decoded) != 24 {
		t.Fatalf("nonce %q: %d characters, %d bytes, %v", first, len(first), len(decoded), err)
	}
	if _, err := authscram.ParseClientFirst([]byte("n,,n=ada,r=" + first)); err != nil {
		t.Errorf("a drawn nonce is not a valid c-nonce: %v", err)
	}
	serverFirst := authscram.EncodeServerFirst(first+second, bytes.Repeat([]byte{1}, 16), defaultParams)
	if _, err := authscram.ParseServerFirst([]byte(serverFirst), first); err != nil {
		t.Errorf("a drawn nonce is not a valid s-nonce: %v", err)
	}
}
