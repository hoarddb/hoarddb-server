package main

import (
	"bytes"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/authscram"
)

// scramVectorsFileName is the scram-argon2id corpus beside v1.json. A driver implements
// the exchange's arithmetic and grammar against it with no server.
const scramVectorsFileName = "scram-argon2id.json"

// scramVectorsAbout is the file's own description, so a driver author reading it needs no other page.
const scramVectorsAbout = "scram-argon2id known answers. " +
	"rfc7677 is RFC 7677 section 3's vector: PBKDF2-SHA-256 at 4096 iterations stands in for Argon2id, and it checks the proof arithmetic. " +
	"exchanges are hoardDB's Argon2id rows at fixed inputs: keys and masks in hex, proof and signature in standard base64, " +
	"the masks are HMAC-SHA256(pepper_key, label || 0x00 || mask_nonce || salt) under a fixed pepper key. " +
	"window rows say whether a client derives at a challenge's parameters; refused_because is informational, accepted is the contract."

// scramVectorFile is the corpus. Field order is the JSON order, so two generations compare byte for byte.
type scramVectorFile struct {
	About     string             `json:"about"`
	Mechanism string             `json:"mechanism"`
	RFC7677   scramRFC7677Row    `json:"rfc7677"`
	Labels    scramLabels        `json:"labels"`
	Exchanges []scramExchangeRow `json:"exchanges"`
	Window    []scramWindowRow   `json:"window"`
}

type scramLabels struct {
	ClientKey     string `json:"client_key"`
	ServerKey     string `json:"server_key"`
	MaskStoredKey string `json:"mask_stored_key"`
	MaskServerKey string `json:"mask_server_key"`
}

type scramRFC7677Row struct {
	Username         string `json:"username"`
	Password         string `json:"password"`
	Salt             string `json:"salt"`
	PBKDF2Iterations int    `json:"pbkdf2_iterations"`
	ClientFirstBare  string `json:"client_first_bare"`
	ServerFirst      string `json:"server_first"`
	ClientFinal      string `json:"client_final"`
	ServerFinal      string `json:"server_final"`
	AuthMessage      string `json:"auth_message"`
	SaltedPassword   string `json:"salted_password"`
	ClientKey        string `json:"client_key"`
	StoredKey        string `json:"stored_key"`
	ServerKey        string `json:"server_key"`
	ClientProof      string `json:"client_proof"`
	ServerSignature  string `json:"server_signature"`
}

type scramExchangeRow struct {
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
}

type scramWindowRow struct {
	Name           string `json:"name"`
	Iterations     uint32 `json:"iterations"`
	MemoryKiB      uint32 `json:"memory_kib"`
	Parallelism    uint8  `json:"parallelism"`
	SaltLen        int    `json:"salt_len"`
	Accepted       bool   `json:"accepted"`
	RefusedBecause string `json:"refused_because,omitempty"`
}

// scramExchangeInput is one hoardDB row's fixed inputs (spec §7: default parameters; a 16-byte and a
// 64-byte salt; a username with ',' and '=').
type scramExchangeInput struct {
	name     string
	username string
	password string
	salt     []byte
	seed     byte
}

// countingBytes is n bytes counting up from first: fixed inputs that are visibly not random.
func countingBytes(first byte, n int) []byte {
	counted := make([]byte, n)
	for i := range counted {
		counted[i] = first + byte(i)
	}
	return counted
}

var (
	scramDefaultParams = authscram.Params{Iterations: 3, MemoryKiB: 65536, Parallelism: 4}
	scramPepperKey     = countingBytes(0xA0, 32)
	scramMaskNonce     = [authscram.MaskNonceLen]byte(countingBytes(0x10, authscram.MaskNonceLen))
	scramInputs        = []scramExchangeInput{
		{name: "default parameters, 16-byte salt", username: "ada", password: "correct horse battery staple", salt: countingBytes(0x01, 16), seed: 0x00},
		{name: "default parameters, 64-byte salt", username: "grace", password: "vectors-scram-password", salt: countingBytes(0x40, 64), seed: 0x40},
		{name: "username with , and =", username: "ops,team=blue", password: "p@ss,word=1", salt: countingBytes(0x80, 32), seed: 0x80},
	}
)

// The RFC 7677 section 3 inputs; the outputs are computed, and authscram's own test holds them to the RFC.
const (
	rfc7677Salt          = "W22ZaJ0SNY7soEsUEjb6gQ=="
	rfc7677ClientNonce   = "rOprNGfwEbeRWgbNEkqO"
	rfc7677CombinedNonce = "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0"
	rfc7677Iterations    = 4096
)

func currentScramVectors() (scramVectorFile, error) {
	rfcRow, err := scramRFC7677()
	if err != nil {
		return scramVectorFile{}, err
	}
	exchanges := make([]scramExchangeRow, 0, len(scramInputs))
	for _, input := range scramInputs {
		row, err := scramExchange(input)
		if err != nil {
			return scramVectorFile{}, err
		}
		exchanges = append(exchanges, row)
	}
	return scramVectorFile{
		About:     scramVectorsAbout,
		Mechanism: authscram.Mechanism,
		RFC7677:   rfcRow,
		Labels: scramLabels{ClientKey: "Client Key", ServerKey: "Server Key",
			MaskStoredKey: authscram.LabelStoredKey, MaskServerKey: authscram.LabelServerKey},
		Exchanges: exchanges,
		Window:    scramWindowRows(),
	}, nil
}

func scramRFC7677() (scramRFC7677Row, error) {
	salt, err := base64.StdEncoding.DecodeString(rfc7677Salt)
	if err != nil {
		return scramRFC7677Row{}, fmt.Errorf("decoding the RFC 7677 salt: %w", err)
	}
	saltedSlice, err := pbkdf2.Key(sha256.New, "pencil", salt, rfc7677Iterations, authscram.KeyLen)
	if err != nil {
		return scramRFC7677Row{}, fmt.Errorf("deriving the RFC 7677 salted password: %w", err)
	}
	salted := [authscram.KeyLen]byte(saltedSlice)
	keys := authscram.KeysFromSaltedPassword(salted)
	clientFirstBare := "n=user,r=" + rfc7677ClientNonce
	serverFirst := "r=" + rfc7677CombinedNonce + ",s=" + rfc7677Salt + ",i=4096"
	authMessage := authscram.AuthMessage([]byte(clientFirstBare), []byte(serverFirst), rfc7677CombinedNonce)
	proof := authscram.Proof(keys.ClientKey, keys.StoredKey, authMessage)
	signature := authscram.ServerSignature(keys.ServerKey, authMessage)
	return scramRFC7677Row{
		Username: "user", Password: "pencil", Salt: rfc7677Salt, PBKDF2Iterations: rfc7677Iterations,
		ClientFirstBare: clientFirstBare, ServerFirst: serverFirst,
		ClientFinal: authscram.EncodeClientFinal(rfc7677CombinedNonce, proof), ServerFinal: authscram.EncodeServerFinal(signature),
		AuthMessage:    string(authMessage),
		SaltedPassword: hex.EncodeToString(salted[:]), ClientKey: hex.EncodeToString(keys.ClientKey[:]),
		StoredKey: hex.EncodeToString(keys.StoredKey[:]), ServerKey: hex.EncodeToString(keys.ServerKey[:]),
		ClientProof: base64.StdEncoding.EncodeToString(proof[:]), ServerSignature: base64.StdEncoding.EncodeToString(signature[:]),
	}, nil
}

func scramExchange(input scramExchangeInput) (scramExchangeRow, error) {
	clientNonce := base64.StdEncoding.EncodeToString(countingBytes(input.seed, 24))
	serverNonce := base64.StdEncoding.EncodeToString(countingBytes(input.seed+0x20, 24))
	combined := clientNonce + serverNonce
	salted, err := authscram.SaltedPassword([]byte(input.password), input.salt, scramDefaultParams)
	if err != nil {
		return scramExchangeRow{}, fmt.Errorf("scram vector %q: %w", input.name, err)
	}
	keys := authscram.KeysFromSaltedPassword(salted)
	clientFirst, err := authscram.EncodeClientFirst(input.username, clientNonce)
	if err != nil {
		return scramExchangeRow{}, fmt.Errorf("scram vector %q: %w", input.name, err)
	}
	serverFirst := authscram.EncodeServerFirst(combined, input.salt, scramDefaultParams)
	authMessage := authscram.AuthMessage([]byte(clientFirst[len("n,,"):]), []byte(serverFirst), combined)
	proof := authscram.Proof(keys.ClientKey, keys.StoredKey, authMessage)
	signature := authscram.ServerSignature(keys.ServerKey, authMessage)
	masks := make(map[string][2][authscram.KeyLen]byte, 2)
	for label, key := range map[string][authscram.KeyLen]byte{authscram.LabelStoredKey: keys.StoredKey, authscram.LabelServerKey: keys.ServerKey} {
		mask, err := authscram.Mask(scramPepperKey, label, scramMaskNonce, input.salt)
		if err != nil {
			return scramExchangeRow{}, fmt.Errorf("scram vector %q: %w", input.name, err)
		}
		masked, err := authscram.MaskKey(scramPepperKey, label, scramMaskNonce, input.salt, key)
		if err != nil {
			return scramExchangeRow{}, fmt.Errorf("scram vector %q: %w", input.name, err)
		}
		masks[label] = [2][authscram.KeyLen]byte{mask, masked}
	}
	stored, server := masks[authscram.LabelStoredKey], masks[authscram.LabelServerKey]
	return scramExchangeRow{
		Name: input.name, Username: input.username, Password: input.password,
		Salt:       base64.StdEncoding.EncodeToString(input.salt),
		Iterations: scramDefaultParams.Iterations, MemoryKiB: scramDefaultParams.MemoryKiB, Parallelism: scramDefaultParams.Parallelism,
		ClientNonce: clientNonce, ServerNonce: serverNonce,
		PepperKey: hex.EncodeToString(scramPepperKey), MaskNonce: hex.EncodeToString(scramMaskNonce[:]),
		ClientFirst: clientFirst, ServerFirst: serverFirst,
		ClientFinal: authscram.EncodeClientFinal(combined, proof), ServerFinal: authscram.EncodeServerFinal(signature),
		AuthMessage:    string(authMessage),
		SaltedPassword: hex.EncodeToString(salted[:]), ClientKey: hex.EncodeToString(keys.ClientKey[:]),
		StoredKey: hex.EncodeToString(keys.StoredKey[:]), ServerKey: hex.EncodeToString(keys.ServerKey[:]),
		ClientProof: base64.StdEncoding.EncodeToString(proof[:]), ServerSignature: base64.StdEncoding.EncodeToString(signature[:]),
		MaskStoredKey: hex.EncodeToString(stored[0][:]), MaskServerKey: hex.EncodeToString(server[0][:]),
		MaskedStoredKey: hex.EncodeToString(stored[1][:]), MaskedServerKey: hex.EncodeToString(server[1][:]),
	}, nil
}

// scramWindowRows are the window's corners and the first value past each edge (spec §6.1: a client refuses a
// challenge outside it).
func scramWindowRows() []scramWindowRow {
	rows := []scramWindowRow{
		{Name: "default parameters", Iterations: 3, MemoryKiB: 65536, Parallelism: 4, SaltLen: 16},
		{Name: "every lower edge", Iterations: authrules.MinArgon2Iterations, MemoryKiB: authrules.MinArgon2MemoryKiB, Parallelism: authrules.MinArgon2Threads, SaltLen: authrules.MinSaltLen},
		{Name: "every upper edge", Iterations: authrules.MaxArgon2Iterations, MemoryKiB: authrules.MaxArgon2MemoryKiB, Parallelism: authrules.MaxArgon2Threads, SaltLen: authrules.MaxSaltLen},
		{Name: "memory one KiB under", Iterations: 3, MemoryKiB: authrules.MinArgon2MemoryKiB - 1, Parallelism: 4, SaltLen: 16},
		{Name: "memory one KiB over", Iterations: 3, MemoryKiB: authrules.MaxArgon2MemoryKiB + 1, Parallelism: 4, SaltLen: 16},
		{Name: "memory 1 GiB", Iterations: 3, MemoryKiB: 1 << 20, Parallelism: 4, SaltLen: 16},
		{Name: "one pass under", Iterations: authrules.MinArgon2Iterations - 1, MemoryKiB: 65536, Parallelism: 4, SaltLen: 16},
		{Name: "one pass over", Iterations: authrules.MaxArgon2Iterations + 1, MemoryKiB: 65536, Parallelism: 4, SaltLen: 16},
		{Name: "no lanes", Iterations: 3, MemoryKiB: 65536, Parallelism: 0, SaltLen: 16},
		{Name: "one lane over", Iterations: 3, MemoryKiB: 65536, Parallelism: authrules.MaxArgon2Threads + 1, SaltLen: 16},
		{Name: "salt one byte short", Iterations: 3, MemoryKiB: 65536, Parallelism: 4, SaltLen: authrules.MinSaltLen - 1},
		{Name: "salt one byte long", Iterations: 3, MemoryKiB: 65536, Parallelism: 4, SaltLen: authrules.MaxSaltLen + 1},
	}
	for i := range rows {
		params := authscram.Params{Iterations: rows[i].Iterations, MemoryKiB: rows[i].MemoryKiB, Parallelism: rows[i].Parallelism}
		rows[i].RefusedBecause = authscram.WindowViolation(params, rows[i].SaltLen)
		rows[i].Accepted = rows[i].RefusedBecause == ""
	}
	return rows
}

// encodeScramVectors is the file's bytes: indented and newline-terminated.
func encodeScramVectors() ([]byte, error) {
	vectors, err := currentScramVectors()
	if err != nil {
		return nil, err
	}
	encoded, err := json.MarshalIndent(vectors, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encoding the scram vectors: %w", err)
	}
	return append(encoded, '\n'), nil
}

// runScramVectors writes the corpus into outDir, or checks the committed one at checkPath. It needs no
// server.
func runScramVectors(outDir, checkPath string, stdout io.Writer) error {
	if outDir != "" {
		if err := os.MkdirAll(outDir, 0o755); err != nil {
			return fmt.Errorf("creating %s: %w", outDir, err)
		}
		encoded, err := encodeScramVectors()
		if err != nil {
			return err
		}
		target := filepath.Join(outDir, scramVectorsFileName)
		if err := os.WriteFile(target, encoded, 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", target, err)
		}
		_, err = fmt.Fprintf(stdout, "wrote %s\n", target)
		return err
	}
	if err := checkScramVectors(checkPath); err != nil {
		return err
	}
	_, err := fmt.Fprintf(stdout, "%s matches authscram at this commit\n", checkPath)
	return err
}

// checkScramVectors compares the committed corpus at path with the current content, byte for byte.
func checkScramVectors(path string) error {
	committed, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading the committed scram vectors: %w (regenerate with 'make scram-vectors')", err)
	}
	current, err := encodeScramVectors()
	if err != nil {
		return err
	}
	if !bytes.Equal(committed, current) {
		return fmt.Errorf("%s does not match authscram at this commit; regenerate with 'make scram-vectors' and review the diff: a changed value is a change to every driver's login", path)
	}
	return nil
}
