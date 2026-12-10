package authscram_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"go/ast"
	"go/parser"
	"go/token"
	"testing"

	"github.com/hoarddb/hoarddb-server/authscram"
)

// The RFC 7677 section 3 vector, as the login exchange carries it (recomputed here, every value).
const (
	rfcUsername       = "user"
	rfcPassword       = "pencil"
	rfcSaltBase64     = "W22ZaJ0SNY7soEsUEjb6gQ=="
	rfcIterations     = 4096
	rfcClientNonce    = "rOprNGfwEbeRWgbNEkqO"
	rfcCombinedNonce  = "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0"
	rfcClientFirst    = "n=user,r=rOprNGfwEbeRWgbNEkqO"
	rfcServerFirst    = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
	rfcAuthMessage    = rfcClientFirst + "," + rfcServerFirst + ",c=biws,r=" + rfcCombinedNonce
	rfcSaltedPassword = "c4a49510323ab4f952cac1fa99441939e78ea74d6be81ddf7096e87513dc615d"
	rfcClientKey      = "a60fc923d67e8644a92d16b96eda5ef4656b0c725c484374be25535576996e8b"
	rfcStoredKey      = "586e5df283e6dceb5c3e791d8b8528ec191e664045ce971792e2e6b5bb13e2a6"
	rfcServerKey      = "c1f3cbc1c13a9d35a14c0990eed97629ea225863e566a4314ab99f3f00e5d9d5"
	rfcClientProof    = "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
	rfcServerSig      = "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
	rfcClientFinal    = "c=biws,r=" + rfcCombinedNonce + ",p=" + rfcClientProof
	rfcServerFinal    = "v=" + rfcServerSig
)

// rfcKeys derives the RFC 7677 keys with PBKDF2 standing in for Argon2id (spec §2: the arithmetic is
// separated from the derivation so this vector checks it).
func rfcKeys(t *testing.T) ([authscram.KeyLen]byte, authscram.Keys) {
	t.Helper()
	salt := mustBase64(t, rfcSaltBase64)
	saltedSlice, err := pbkdf2.Key(sha256.New, rfcPassword, salt, rfcIterations, authscram.KeyLen)
	if err != nil {
		t.Fatalf("pbkdf2: %v", err)
	}
	var salted [authscram.KeyLen]byte
	copy(salted[:], saltedSlice)
	return salted, authscram.KeysFromSaltedPassword(salted)
}

func mustBase64(t *testing.T, text string) []byte {
	t.Helper()
	decoded, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		t.Fatalf("decoding %q: %v", text, err)
	}
	return decoded
}

// TestProofArithmeticMatchesRFC7677: ClientKey, StoredKey, ServerKey, ClientProof and ServerSignature
// equal RFC 7677's values byte for byte, and each check accepts its own value (kills M14: a swapped
// label, ClientSignature keyed with ClientKey, ClientProof built from StoredKey).
func TestProofArithmeticMatchesRFC7677(t *testing.T) {
	salted, keys := rfcKeys(t)
	if got := hex.EncodeToString(salted[:]); got != rfcSaltedPassword {
		t.Fatalf("SaltedPassword is %s, RFC 7677 says %s (the PBKDF2 stand-in is wrong, not authscram)", got, rfcSaltedPassword)
	}
	for _, check := range []struct {
		name string
		got  [authscram.KeyLen]byte
		want string
	}{
		{"ClientKey", keys.ClientKey, rfcClientKey},
		{"StoredKey", keys.StoredKey, rfcStoredKey},
		{"ServerKey", keys.ServerKey, rfcServerKey},
	} {
		if got := hex.EncodeToString(check.got[:]); got != check.want {
			t.Errorf("%s is %s, RFC 7677 says %s", check.name, got, check.want)
		}
	}
	authMessage := []byte(rfcAuthMessage)
	proof := authscram.Proof(keys.ClientKey, keys.StoredKey, authMessage)
	if got := base64.StdEncoding.EncodeToString(proof[:]); got != rfcClientProof {
		t.Errorf("ClientProof is %s, RFC 7677 says %s", got, rfcClientProof)
	}
	signature := authscram.ServerSignature(keys.ServerKey, authMessage)
	if got := base64.StdEncoding.EncodeToString(signature[:]); got != rfcServerSig {
		t.Errorf("ServerSignature is %s, RFC 7677 says %s", got, rfcServerSig)
	}
	if !authscram.Verify(keys.StoredKey, authMessage, mustBase64(t, rfcClientProof)) {
		t.Error("Verify refused RFC 7677's own ClientProof")
	}
	if !authscram.CheckServerSignature(keys.ServerKey, authMessage, mustBase64(t, rfcServerSig)) {
		t.Error("CheckServerSignature refused RFC 7677's own ServerSignature")
	}
	if got := authscram.EncodeClientFinal(rfcCombinedNonce, proof); got != rfcClientFinal {
		t.Errorf("client-final is %q, RFC 7677 says %q", got, rfcClientFinal)
	}
	if got := authscram.EncodeServerFinal(signature); got != rfcServerFinal {
		t.Errorf("server-final is %q, RFC 7677 says %q", got, rfcServerFinal)
	}
}

// TestAuthMessageMatchesRFC7677: AuthMessage is client-first-bare, server-first and client-final-without-proof
// joined by commas, from the bytes as given (kills M5: a part missing).
func TestAuthMessageMatchesRFC7677(t *testing.T) {
	got := authscram.AuthMessage([]byte(rfcClientFirst), []byte(rfcServerFirst), rfcCombinedNonce)
	if string(got) != rfcAuthMessage {
		t.Fatalf("AuthMessage is\n  %q\nRFC 7677 says\n  %q", got, rfcAuthMessage)
	}
	if got := authscram.ClientFinalWithoutProof(rfcCombinedNonce); got != "c=biws,r="+rfcCombinedNonce {
		t.Errorf("client-final-without-proof is %q", got)
	}
	if got := authscram.EscapeSaslname(rfcUsername); got != rfcUsername {
		t.Errorf("saslname of %q is %q", rfcUsername, got)
	}
	parsed, err := authscram.ParseClientFinal([]byte(rfcClientFinal))
	if err != nil {
		t.Fatalf("ParseClientFinal refused RFC 7677's client-final: %v", err)
	}
	if parsed.Nonce != rfcCombinedNonce || base64.StdEncoding.EncodeToString(parsed.Proof[:]) != rfcClientProof {
		t.Errorf("ParseClientFinal read nonce %q proof %x", parsed.Nonce, parsed.Proof)
	}
	signature, err := authscram.ParseServerFinal([]byte(rfcServerFinal))
	if err != nil {
		t.Fatalf("ParseServerFinal refused RFC 7677's server-final: %v", err)
	}
	if base64.StdEncoding.EncodeToString(signature[:]) != rfcServerSig {
		t.Errorf("ParseServerFinal read %x", signature)
	}
}

// TestVerifyRefusesEmptyAndShortProof: any proof whose length is not 32 is false, and so is a 32-byte proof
// with one bit wrong (kills M2 and M3).
func TestVerifyRefusesEmptyAndShortProof(t *testing.T) {
	_, keys := rfcKeys(t)
	authMessage := []byte(rfcAuthMessage)
	goodProof := mustBase64(t, rfcClientProof)
	if !authscram.Verify(keys.StoredKey, authMessage, goodProof) {
		t.Fatal("Verify refused the good proof, so the refusals below prove nothing")
	}
	flipped := bytes.Clone(goodProof)
	flipped[authscram.KeyLen-1] ^= 0x01
	for _, refused := range []struct {
		name  string
		proof []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"one byte", goodProof[:1]},
		{"31 bytes", goodProof[:31]},
		{"33 bytes", append(bytes.Clone(goodProof), 0)},
		{"64 bytes", append(bytes.Clone(goodProof), goodProof...)},
		{"32 zero bytes", make([]byte, authscram.KeyLen)},
		{"one bit flipped", flipped},
		{"the ServerSignature", mustBase64(t, rfcServerSig)},
	} {
		if authscram.Verify(keys.StoredKey, authMessage, refused.proof) {
			t.Errorf("Verify accepted a proof that is %s", refused.name)
		}
	}
	if authscram.Verify(keys.StoredKey, []byte(rfcAuthMessage+"x"), goodProof) {
		t.Error("Verify accepted the proof over a different AuthMessage")
	}
	if authscram.CheckServerSignature(keys.ServerKey, authMessage, goodProof) {
		t.Error("CheckServerSignature accepted the ClientProof as a ServerSignature")
	}
	if authscram.CheckServerSignature(keys.ServerKey, authMessage, nil) {
		t.Error("CheckServerSignature accepted an empty signature")
	}
}

// TestVerifyComparesInConstantTime: the final comparison in Verify is subtle.ConstantTimeCompare, and
// neither Verify nor CheckServerSignature compares secrets with bytes.Equal or == (an AST check; kills M1).
func TestVerifyComparesInConstantTime(t *testing.T) {
	fileSet := token.NewFileSet()
	parsed, err := parser.ParseFile(fileSet, "authscram.go", nil, 0)
	if err != nil {
		t.Fatalf("parsing authscram.go: %v", err)
	}
	wantCall := map[string]string{"Verify": "subtle.ConstantTimeCompare", "CheckServerSignature": "hmac.Equal"}
	found := map[string]bool{}
	for _, decl := range parsed.Decls {
		function, ok := decl.(*ast.FuncDecl)
		if !ok || wantCall[function.Name.Name] == "" {
			continue
		}
		name := function.Name.Name
		found[name] = true
		sawWanted := false
		ast.Inspect(function.Body, func(node ast.Node) bool {
			switch expr := node.(type) {
			case *ast.CallExpr:
				called := calleeName(expr.Fun)
				switch called {
				case wantCall[name]:
					sawWanted = true
				case "bytes.Equal", "slices.Equal", "reflect.DeepEqual", "bytes.Compare":
					t.Errorf("%s compares with %s at %s, which returns at the first difference", name, called, fileSet.Position(expr.Pos()))
				}
			case *ast.BinaryExpr:
				if (expr.Op == token.EQL || expr.Op == token.NEQ) && !isPublicOperand(expr.X) && !isPublicOperand(expr.Y) {
					t.Errorf("%s compares two computed values with %s at %s; only a length or a constant may be compared that way", name, expr.Op, fileSet.Position(expr.Pos()))
				}
			}
			return true
		})
		if !sawWanted {
			t.Errorf("%s does not call %s", name, wantCall[name])
		}
	}
	for name := range wantCall {
		if !found[name] {
			t.Errorf("authscram.go has no function %s", name)
		}
	}
}

func calleeName(fun ast.Expr) string {
	selector, ok := fun.(*ast.SelectorExpr)
	if !ok {
		if ident, ok := fun.(*ast.Ident); ok {
			return ident.Name
		}
		return ""
	}
	if pkg, ok := selector.X.(*ast.Ident); ok {
		return pkg.Name + "." + selector.Sel.Name
	}
	return selector.Sel.Name
}

// isPublicOperand is true for an operand that holds no secret: a literal, a named constant or a len() call.
func isPublicOperand(expr ast.Expr) bool {
	switch operand := expr.(type) {
	case *ast.BasicLit:
		return true
	case *ast.Ident:
		return operand.Name == "KeyLen" || operand.Name == "nil"
	case *ast.CallExpr:
		return calleeName(operand.Fun) == "len"
	}
	return false
}

// argon2idKnownAnswers are SaltedPassword values committed in clients/testdata/driver-vectors/v1.json before
// this package existed (cmd/gen-testvectors/ring_users_cases.go:ringCredential, password
// "vectors-user-password", sixteen copies of the seed byte as salt, 3 passes, 64 MiB, 4 lanes), so they check
// the Argon2id call independently of the code under test.
var argon2idKnownAnswers = []struct {
	seed   byte
	salted string
}{
	{0x01, "uTf8HSiNgVnNjvGOHvvei4LVHYE3gdsVTSmVV9AE0Tw="},
	{0x02, "WaLUzkKeP+siBL4KRgF7D8COcqFO3v3OgYXY5pitAfg="},
}

var defaultParams = authscram.Params{Iterations: 3, MemoryKiB: 65536, Parallelism: 4}

// TestSaltedPasswordArgon2idKnownAnswers: SaltedPassword is Argon2id with the work factor in the right
// argument positions and a 32-byte output; Derive computes the keys from that same value.
func TestSaltedPasswordArgon2idKnownAnswers(t *testing.T) {
	for _, known := range argon2idKnownAnswers {
		salt := bytes.Repeat([]byte{known.seed}, 16)
		password := []byte("vectors-user-password")
		salted, err := authscram.SaltedPassword(password, salt, defaultParams)
		if err != nil {
			t.Fatalf("seed %#x: %v", known.seed, err)
		}
		if got := base64.StdEncoding.EncodeToString(salted[:]); got != known.salted {
			t.Errorf("seed %#x: SaltedPassword is %s, the committed known answer is %s", known.seed, got, known.salted)
		}
		keys, err := authscram.Derive(password, salt, defaultParams)
		if err != nil {
			t.Fatalf("seed %#x: Derive: %v", known.seed, err)
		}
		if keys != authscram.KeysFromSaltedPassword(salted) {
			t.Errorf("seed %#x: Derive's keys are not KeysFromSaltedPassword(SaltedPassword)", known.seed)
		}
		if !bytes.Equal(password, []byte("vectors-user-password")) {
			t.Errorf("seed %#x: Derive changed the caller's password bytes", known.seed)
		}
	}
}

// TestDeriveRefusesParametersOutsideTheWindow: a work factor or salt outside the credential window is an error,
// never a panic inside Argon2id or a gigabyte allocation (M18 at the library: every deriver stays inside it).
func TestDeriveRefusesParametersOutsideTheWindow(t *testing.T) {
	salt16 := bytes.Repeat([]byte{7}, 16)
	for _, refused := range []struct {
		name   string
		params authscram.Params
		salt   []byte
	}{
		{"zero parameters", authscram.Params{}, salt16},
		{"zero passes", authscram.Params{Iterations: 0, MemoryKiB: 65536, Parallelism: 4}, salt16},
		{"zero lanes", authscram.Params{Iterations: 3, MemoryKiB: 65536, Parallelism: 0}, salt16},
		{"seven passes", authscram.Params{Iterations: 7, MemoryKiB: 65536, Parallelism: 4}, salt16},
		{"1 GiB", authscram.Params{Iterations: 3, MemoryKiB: 1 << 20, Parallelism: 4}, salt16},
		{"32 MiB", authscram.Params{Iterations: 3, MemoryKiB: 32768, Parallelism: 4}, salt16},
		{"17 lanes", authscram.Params{Iterations: 3, MemoryKiB: 65536, Parallelism: 17}, salt16},
		{"15-byte salt", defaultParams, salt16[:15]},
		{"65-byte salt", defaultParams, bytes.Repeat([]byte{7}, 65)},
		{"no salt", defaultParams, nil},
	} {
		if _, err := authscram.Derive([]byte("pw"), refused.salt, refused.params); err == nil {
			t.Errorf("Derive accepted %s", refused.name)
		}
		if _, err := authscram.SaltedPassword([]byte("pw"), refused.salt, refused.params); err == nil {
			t.Errorf("SaltedPassword accepted %s", refused.name)
		}
		if authscram.WindowViolation(refused.params, len(refused.salt)) == "" {
			t.Errorf("WindowViolation found nothing wrong with %s", refused.name)
		}
	}
	if violation := authscram.WindowViolation(defaultParams, 16); violation != "" {
		t.Errorf("WindowViolation refused the default parameters: %s", violation)
	}
}

var (
	testPepperKey  = bytes.Repeat([]byte{0xA5}, 32)
	testMaskNonce  = [authscram.MaskNonceLen]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	testMaskedSalt = bytes.Repeat([]byte{0x3C}, 16)
)

// specMask is §3.2's formula written out, so the package is held to the text and not to itself.
func specMask(pepperKey []byte, label string, maskNonce [authscram.MaskNonceLen]byte, salt []byte) [authscram.KeyLen]byte {
	mac := hmac.New(sha256.New, pepperKey)
	mac.Write([]byte(label))
	mac.Write([]byte{0x00})
	mac.Write(maskNonce[:])
	mac.Write(salt)
	var mask [authscram.KeyLen]byte
	copy(mask[:], mac.Sum(nil))
	return mask
}

// TestMaskMatchesTheSpecFormula: Mask is HMAC-SHA256(K, label || 0x00 || mask nonce || salt) for both labels,
// and MaskKey is the key XOR that mask (kills M21: the nonce left out; M13: keys left unmasked).
func TestMaskMatchesTheSpecFormula(t *testing.T) {
	_, keys := rfcKeys(t)
	for _, label := range []string{authscram.LabelStoredKey, authscram.LabelServerKey} {
		mask, err := authscram.Mask(testPepperKey, label, testMaskNonce, testMaskedSalt)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if want := specMask(testPepperKey, label, testMaskNonce, testMaskedSalt); mask != want {
			t.Errorf("%s: mask is %x, §3.2 gives %x", label, mask, want)
		}
		masked, err := authscram.MaskKey(testPepperKey, label, testMaskNonce, testMaskedSalt, keys.StoredKey)
		if err != nil {
			t.Fatalf("%s: MaskKey: %v", label, err)
		}
		for i := range masked {
			if masked[i] != keys.StoredKey[i]^mask[i] {
				t.Fatalf("%s: masked byte %d is %#x, want key XOR mask %#x", label, i, masked[i], keys.StoredKey[i]^mask[i])
			}
		}
		if masked == keys.StoredKey {
			t.Errorf("%s: the masked key equals the key", label)
		}
		unmasked, err := authscram.MaskKey(testPepperKey, label, testMaskNonce, testMaskedSalt, masked)
		if err != nil {
			t.Fatalf("%s: unmasking: %v", label, err)
		}
		if unmasked != keys.StoredKey {
			t.Errorf("%s: unmasking under the same inputs did not give the key back", label)
		}
	}
}

// TestMaskBindsSalt: every input of the mask changes it: the salt, the mask nonce, the label and the key.
func TestMaskBindsSalt(t *testing.T) {
	base, err := authscram.Mask(testPepperKey, authscram.LabelStoredKey, testMaskNonce, testMaskedSalt)
	if err != nil {
		t.Fatal(err)
	}
	otherSalt := bytes.Clone(testMaskedSalt)
	otherSalt[0] ^= 1
	otherNonce := testMaskNonce
	otherNonce[15] ^= 1
	otherKey := bytes.Clone(testPepperKey)
	otherKey[31] ^= 1
	for _, variant := range []struct {
		name      string
		pepperKey []byte
		label     string
		nonce     [authscram.MaskNonceLen]byte
		salt      []byte
	}{
		{"another salt", testPepperKey, authscram.LabelStoredKey, testMaskNonce, otherSalt},
		{"a longer salt", testPepperKey, authscram.LabelStoredKey, testMaskNonce, append(bytes.Clone(testMaskedSalt), 0)},
		{"another mask nonce", testPepperKey, authscram.LabelStoredKey, otherNonce, testMaskedSalt},
		{"the other label", testPepperKey, authscram.LabelServerKey, testMaskNonce, testMaskedSalt},
		{"another pepper key", otherKey, authscram.LabelStoredKey, testMaskNonce, testMaskedSalt},
	} {
		mask, err := authscram.Mask(variant.pepperKey, variant.label, variant.nonce, variant.salt)
		if err != nil {
			t.Fatalf("%s: %v", variant.name, err)
		}
		if mask == base {
			t.Errorf("the mask did not change with %s", variant.name)
		}
	}
}

// TestMaskedKeysUnmaskOnlyUnderTheirPepper: a StoredKey unmasked under the wrong pepper key is a key no proof
// verifies against; under the right one the real proof verifies.
func TestMaskedKeysUnmaskOnlyUnderTheirPepper(t *testing.T) {
	_, keys := rfcKeys(t)
	masked, err := authscram.MaskKey(testPepperKey, authscram.LabelStoredKey, testMaskNonce, testMaskedSalt, keys.StoredKey)
	if err != nil {
		t.Fatal(err)
	}
	wrongKey := bytes.Repeat([]byte{0x5A}, 32)
	wrongUnmask, err := authscram.MaskKey(wrongKey, authscram.LabelStoredKey, testMaskNonce, testMaskedSalt, masked)
	if err != nil {
		t.Fatal(err)
	}
	proof := mustBase64(t, rfcClientProof)
	if authscram.Verify(wrongUnmask, []byte(rfcAuthMessage), proof) {
		t.Error("a StoredKey unmasked under the wrong pepper key verified the proof")
	}
	rightUnmask, err := authscram.MaskKey(testPepperKey, authscram.LabelStoredKey, testMaskNonce, testMaskedSalt, masked)
	if err != nil {
		t.Fatal(err)
	}
	if !authscram.Verify(rightUnmask, []byte(rfcAuthMessage), proof) {
		t.Error("the StoredKey unmasked under its own pepper key refused the proof")
	}
}

// TestMaskRefusesUnknownLabelAndEmptyKey: the mask takes only §3.2's two labels and a non-empty pepper key, so
// a caller cannot mask under another domain or under an unset key by mistake.
func TestMaskRefusesUnknownLabelAndEmptyKey(t *testing.T) {
	if _, err := authscram.Mask(testPepperKey, "hoardDB scram-argon2id v1 client_key", testMaskNonce, testMaskedSalt); err == nil {
		t.Error("Mask accepted a label §3.2 does not define")
	}
	if _, err := authscram.Mask(nil, authscram.LabelStoredKey, testMaskNonce, testMaskedSalt); err == nil {
		t.Error("Mask accepted an empty pepper key")
	}
	if _, err := authscram.MaskKey(nil, authscram.LabelServerKey, testMaskNonce, testMaskedSalt, [authscram.KeyLen]byte{}); err == nil {
		t.Error("MaskKey accepted an empty pepper key")
	}
}

// TestNewMaskNonceIsRandom: two draws differ and neither is all zero.
func TestNewMaskNonceIsRandom(t *testing.T) {
	first, err := authscram.NewMaskNonce()
	if err != nil {
		t.Fatal(err)
	}
	second, err := authscram.NewMaskNonce()
	if err != nil {
		t.Fatal(err)
	}
	if first == second || first == [authscram.MaskNonceLen]byte{} {
		t.Errorf("mask nonces %x and %x", first, second)
	}
}
