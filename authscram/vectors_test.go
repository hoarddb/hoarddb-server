package authscram_test

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"testing"

	"github.com/hoarddb/hoarddb-server/authscram"
)

// scramVectorsPath is the generated corpus the drivers implement the exchange against
// (cmd/gen-testvectors -scram-out). privateTreeMarker exists only in the private tree: the published
// server tree has no clients/ directory and so no file to read.
const (
	scramVectorsPath  = "../../clients/testdata/driver-vectors/scram-argon2id.json"
	privateTreeMarker = "../../scripts/ci.sh"
)

// scramVectorFile is read here with its own struct, not the generator's, so a field renamed on one side fails.
type scramVectorFile struct {
	Mechanism string `json:"mechanism"`
	Exchanges []struct {
		Name            string `json:"name"`
		Username        string `json:"username"`
		Password        string `json:"password"`
		Salt            string `json:"salt"`
		Iterations      uint32 `json:"iterations"`
		MemoryKiB       uint32 `json:"memory_kib"`
		Parallelism     uint8  `json:"parallelism"`
		ClientNonce     string `json:"client_nonce"`
		ServerNonce     string `json:"server_nonce"`
		PepperKey       string `json:"pepper_key"`
		MaskNonce       string `json:"mask_nonce"`
		ClientFirst     string `json:"client_first"`
		ServerFirst     string `json:"server_first"`
		ClientFinal     string `json:"client_final"`
		ServerFinal     string `json:"server_final"`
		AuthMessage     string `json:"auth_message"`
		SaltedPassword  string `json:"salted_password"`
		ClientKey       string `json:"client_key"`
		StoredKey       string `json:"stored_key"`
		ServerKey       string `json:"server_key"`
		ClientProof     string `json:"client_proof"`
		ServerSignature string `json:"server_signature"`
		MaskStoredKey   string `json:"mask_stored_key"`
		MaskServerKey   string `json:"mask_server_key"`
		MaskedStoredKey string `json:"masked_stored_key"`
		MaskedServerKey string `json:"masked_server_key"`
	} `json:"exchanges"`
	Window []struct {
		Name        string `json:"name"`
		Iterations  uint32 `json:"iterations"`
		MemoryKiB   uint32 `json:"memory_kib"`
		Parallelism uint8  `json:"parallelism"`
		SaltLen     int    `json:"salt_len"`
		Accepted    bool   `json:"accepted"`
	} `json:"window"`
}

func readScramVectors(t *testing.T) scramVectorFile {
	t.Helper()
	raw, err := os.ReadFile(scramVectorsPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if _, markerErr := os.Stat(privateTreeMarker); errors.Is(markerErr, fs.ErrNotExist) {
				t.Skipf("published server tree: clients/ is not part of it, so there is no %s", scramVectorsPath)
			}
		}
		t.Fatalf("reading %s: %v; generate it with 'make scram-vectors' (hoardDB/Makefile)", scramVectorsPath, err)
	}
	var vectors scramVectorFile
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatalf("decoding %s: %v", scramVectorsPath, err)
	}
	if len(vectors.Exchanges) < 3 || len(vectors.Window) == 0 {
		t.Fatalf("%s holds %d exchanges and %d window rows; spec §7 asks for three and a set", scramVectorsPath, len(vectors.Exchanges), len(vectors.Window))
	}
	return vectors
}

func hexOf(key [authscram.KeyLen]byte) string { return hex.EncodeToString(key[:]) }

// TestDeriveLabelsAndXorOrder: every hoardDB row of scram-argon2id.json is what Derive, the codec, Proof,
// ServerSignature and Mask produce from the row's inputs (kills M14 and pins the Argon2id known answers the
// drivers are held to).
func TestDeriveLabelsAndXorOrder(t *testing.T) {
	vectors := readScramVectors(t)
	if vectors.Mechanism != authscram.Mechanism {
		t.Errorf("mechanism is %q, want %q", vectors.Mechanism, authscram.Mechanism)
	}
	for _, row := range vectors.Exchanges {
		salt, err := base64.StdEncoding.DecodeString(row.Salt)
		if err != nil {
			t.Fatalf("%s: salt: %v", row.Name, err)
		}
		params := authscram.Params{Iterations: row.Iterations, MemoryKiB: row.MemoryKiB, Parallelism: row.Parallelism}
		salted, err := authscram.SaltedPassword([]byte(row.Password), salt, params)
		if err != nil {
			t.Fatalf("%s: %v", row.Name, err)
		}
		keys := authscram.KeysFromSaltedPassword(salted)
		clientFirst, err := authscram.EncodeClientFirst(row.Username, row.ClientNonce)
		if err != nil {
			t.Fatalf("%s: %v", row.Name, err)
		}
		combined := row.ClientNonce + row.ServerNonce
		serverFirst := authscram.EncodeServerFirst(combined, salt, params)
		authMessage := authscram.AuthMessage([]byte(clientFirst[3:]), []byte(serverFirst), combined)
		proof := authscram.Proof(keys.ClientKey, keys.StoredKey, authMessage)
		signature := authscram.ServerSignature(keys.ServerKey, authMessage)
		pepperKey, err := hex.DecodeString(row.PepperKey)
		if err != nil {
			t.Fatalf("%s: pepper key: %v", row.Name, err)
		}
		maskNonceBytes, err := hex.DecodeString(row.MaskNonce)
		if err != nil || len(maskNonceBytes) != authscram.MaskNonceLen {
			t.Fatalf("%s: mask nonce %q: %v", row.Name, row.MaskNonce, err)
		}
		maskNonce := [authscram.MaskNonceLen]byte(maskNonceBytes)
		maskStored, err := authscram.Mask(pepperKey, authscram.LabelStoredKey, maskNonce, salt)
		if err != nil {
			t.Fatalf("%s: %v", row.Name, err)
		}
		maskServer, err := authscram.Mask(pepperKey, authscram.LabelServerKey, maskNonce, salt)
		if err != nil {
			t.Fatalf("%s: %v", row.Name, err)
		}
		maskedStored, err := authscram.MaskKey(pepperKey, authscram.LabelStoredKey, maskNonce, salt, keys.StoredKey)
		if err != nil {
			t.Fatalf("%s: %v", row.Name, err)
		}
		maskedServer, err := authscram.MaskKey(pepperKey, authscram.LabelServerKey, maskNonce, salt, keys.ServerKey)
		if err != nil {
			t.Fatalf("%s: %v", row.Name, err)
		}
		for _, check := range []struct{ field, got, want string }{
			{"salted_password", hexOf(salted), row.SaltedPassword},
			{"client_key", hexOf(keys.ClientKey), row.ClientKey},
			{"stored_key", hexOf(keys.StoredKey), row.StoredKey},
			{"server_key", hexOf(keys.ServerKey), row.ServerKey},
			{"client_first", clientFirst, row.ClientFirst},
			{"server_first", serverFirst, row.ServerFirst},
			{"auth_message", string(authMessage), row.AuthMessage},
			{"client_proof", base64.StdEncoding.EncodeToString(proof[:]), row.ClientProof},
			{"server_signature", base64.StdEncoding.EncodeToString(signature[:]), row.ServerSignature},
			{"client_final", authscram.EncodeClientFinal(combined, proof), row.ClientFinal},
			{"server_final", authscram.EncodeServerFinal(signature), row.ServerFinal},
			{"mask_stored_key", hexOf(maskStored), row.MaskStoredKey},
			{"mask_server_key", hexOf(maskServer), row.MaskServerKey},
			{"masked_stored_key", hexOf(maskedStored), row.MaskedStoredKey},
			{"masked_server_key", hexOf(maskedServer), row.MaskedServerKey},
		} {
			if check.got != check.want {
				t.Errorf("%s: %s is %q, the file says %q", row.Name, check.field, check.got, check.want)
			}
		}
		if _, err := authscram.ParseClientFirst([]byte(row.ClientFirst)); err != nil {
			t.Errorf("%s: the file's client-first is refused: %v", row.Name, err)
		}
		if _, err := authscram.ParseServerFirst([]byte(row.ServerFirst), row.ClientNonce); err != nil {
			t.Errorf("%s: the file's server-first is refused: %v", row.Name, err)
		}
		finalProof, err := authscram.ParseClientFinal([]byte(row.ClientFinal))
		if err != nil {
			t.Fatalf("%s: the file's client-final is refused: %v", row.Name, err)
		}
		if !authscram.Verify(keys.StoredKey, []byte(row.AuthMessage), finalProof.Proof[:]) {
			t.Errorf("%s: Verify refused the file's proof", row.Name)
		}
	}
	for _, row := range vectors.Window {
		params := authscram.Params{Iterations: row.Iterations, MemoryKiB: row.MemoryKiB, Parallelism: row.Parallelism}
		violation := authscram.WindowViolation(params, row.SaltLen)
		if accepted := violation == ""; accepted != row.Accepted {
			t.Errorf("window row %q: accepted is %v (%q), the file says %v", row.Name, accepted, violation, row.Accepted)
		}
	}
}
