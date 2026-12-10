package authscram

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Mechanism is the AuthRequest mechanism name of the exchange.
const Mechanism = "scram-argon2id"

// Nonce bounds (§4.2). A c-nonce is 24 to 64 printable characters other than ','; the s-nonce a
// client accepts after its own c-nonce is at least 24 characters (RFC 5802 §5.1). NewNonce draws
// nonceBytes random bytes, 32 characters of standard base64.
const (
	MinClientNonceLen = 24
	MaxClientNonceLen = 64
	MinServerNonceLen = 24
	nonceBytes        = 24
)

// maxUsernameBytes is the longest decoded username, the same bound the user store holds a name to
// (cluster/wire's ringMaxName, applied by checkUserText).
const maxUsernameBytes = 1021

// gs2Header is the only GS2 header accepted: no channel binding, no authorization identity.
const gs2Header = "n,,"

// channelBindingNone is base64("n,,"), the only c= value a client-final may carry.
const channelBindingNone = "biws"

// ErrGrammar is matched (errors.Is) by every refusal of a message that breaks §4.2's grammar. The
// refusal's own text names the rule broken, so the server can put it in its EXCHANGE refusal.
var ErrGrammar = errors.New("the message breaks the scram-argon2id grammar")

// grammarError is a refusal whose text is the rule broken and which matches ErrGrammar.
type grammarError struct{ rule string }

func (e *grammarError) Error() string { return e.rule }

func (e *grammarError) Is(target error) bool { return target == ErrGrammar }

func grammarf(format string, args ...any) error {
	return &grammarError{rule: fmt.Sprintf(format, args...)}
}

// ClientFirst is a parsed client-first message. Bare is a copy of the received client-first-bare
// bytes: AuthMessage is built from it, never from a re-encoding.
type ClientFirst struct {
	Username string
	Nonce    string
	Bare     []byte
}

// ServerFirst is a parsed server-first message: the combined nonce, the salt and the work factor.
type ServerFirst struct {
	Nonce  string
	Salt   []byte
	Params Params
}

// ClientFinal is a parsed client-final message: the combined nonce and the 32-byte ClientProof.
type ClientFinal struct {
	Nonce string
	Proof [KeyLen]byte
}

// NewNonce draws a nonce: 24 bytes from crypto/rand as standard base64. Both the client's c-nonce
// and the server's per-connection s-nonce are drawn this way.
func NewNonce() (string, error) {
	var drawn [nonceBytes]byte
	if _, err := rand.Read(drawn[:]); err != nil {
		return "", fmt.Errorf("drawing a login nonce: %w", err)
	}
	return base64.StdEncoding.EncodeToString(drawn[:]), nil
}

// EscapeSaslname writes a username as an RFC 5802 saslname: '=' as "=3D" and ',' as "=2C".
func EscapeSaslname(name string) string {
	return strings.ReplaceAll(strings.ReplaceAll(name, "=", "=3D"), ",", "=2C")
}

// UnescapeSaslname decodes a saslname. Only the upper-case escapes "=2C" and "=3D" are taken, so
// decoding then escaping gives back the same text; any other '=' and any raw ',' is refused, and
// the decoded name must be a valid username.
func UnescapeSaslname(escaped string) (string, error) {
	if len(escaped) > 3*maxUsernameBytes {
		return "", grammarf("the username is %d bytes escaped, longer than any %d-byte name", len(escaped), maxUsernameBytes)
	}
	var decoded strings.Builder
	for i := 0; i < len(escaped); i++ {
		switch escaped[i] {
		case ',':
			return "", grammarf("the username holds a raw ',' at byte %d; a saslname writes it as =2C", i)
		case '=':
			switch escape := escaped[i+1 : min(i+3, len(escaped))]; escape {
			case "2C":
				decoded.WriteByte(',')
			case "3D":
				decoded.WriteByte('=')
			default:
				return "", grammarf("the username has '=' followed by %q at byte %d; a saslname takes only =2C and =3D, upper case", escape, i)
			}
			i += 2
		default:
			decoded.WriteByte(escaped[i])
		}
	}
	name := decoded.String()
	if err := checkUsername(name); err != nil {
		return "", err
	}
	return name, nil
}

// checkUsername holds a name to the user store's rule: 1 to 1021 bytes of UTF-8, no control
// character.
func checkUsername(name string) error {
	if len(name) == 0 || len(name) > maxUsernameBytes {
		return grammarf("the username is %d bytes and it is 1 to %d", len(name), maxUsernameBytes)
	}
	if !utf8.ValidString(name) {
		return grammarf("the username is not valid UTF-8")
	}
	if at := strings.IndexFunc(name, unicode.IsControl); at >= 0 {
		return grammarf("the username has a control character at byte %d", at)
	}
	return nil
}

// isPrintable is RFC 5802's printable: %x21-2B / %x2D-7E, every visible ASCII character but ','.
func isPrintable(text string) bool {
	for i := 0; i < len(text); i++ {
		if c := text[i]; c < 0x21 || c > 0x7E || c == ',' {
			return false
		}
	}
	return true
}

func checkClientNonce(nonce string) error {
	if len(nonce) < MinClientNonceLen || len(nonce) > MaxClientNonceLen {
		return grammarf("the client nonce is %d characters and it is %d to %d", len(nonce), MinClientNonceLen, MaxClientNonceLen)
	}
	if !isPrintable(nonce) {
		return grammarf("the client nonce holds a character other than printable ASCII without ','")
	}
	return nil
}

// EncodeClientFirst builds client-first: "n,,n=" saslname ",r=" c-nonce. The client-first-bare
// for AuthMessage is the result after its first three bytes.
func EncodeClientFirst(username, clientNonce string) (string, error) {
	if err := checkUsername(username); err != nil {
		return "", err
	}
	if err := checkClientNonce(clientNonce); err != nil {
		return "", err
	}
	return gs2Header + "n=" + EscapeSaslname(username) + ",r=" + clientNonce, nil
}

// ParseClientFirst parses client-first. It refuses any GS2 header but "n,,", any attribute but
// n= then r=, and a nonce outside §4.2's bounds.
func ParseClientFirst(message []byte) (ClientFirst, error) {
	if !bytes.HasPrefix(message, []byte(gs2Header)) {
		return ClientFirst{}, grammarf("the client-first message does not start with %q: hoardDB takes no channel binding and no authorization identity", gs2Header)
	}
	bare := message[len(gs2Header):]
	attributes := strings.Split(string(bare), ",")
	if len(attributes) != 2 {
		return ClientFirst{}, grammarf("the client-first message has %d attributes and it has exactly two, n= then r=", len(attributes))
	}
	escapedName, ok := strings.CutPrefix(attributes[0], "n=")
	if !ok {
		return ClientFirst{}, grammarf("the client-first message's first attribute is not n=")
	}
	nonce, ok := strings.CutPrefix(attributes[1], "r=")
	if !ok {
		return ClientFirst{}, grammarf("the client-first message's second attribute is not r=")
	}
	username, err := UnescapeSaslname(escapedName)
	if err != nil {
		return ClientFirst{}, err
	}
	if err := checkClientNonce(nonce); err != nil {
		return ClientFirst{}, err
	}
	return ClientFirst{Username: username, Nonce: nonce, Bare: bytes.Clone(bare)}, nil
}

// EncodeServerFirst builds server-first: "r=" combined nonce ",s=" base64(salt) ",i=" passes
// ",k=" memory KiB ",l=" lanes. k and l are hoardDB's attributes; RFC 5802 reserves m.
func EncodeServerFirst(combinedNonce string, salt []byte, p Params) string {
	return "r=" + combinedNonce +
		",s=" + base64.StdEncoding.EncodeToString(salt) +
		",i=" + strconv.FormatUint(uint64(p.Iterations), 10) +
		",k=" + strconv.FormatUint(uint64(p.MemoryKiB), 10) +
		",l=" + strconv.FormatUint(uint64(p.Parallelism), 10)
}

// ParseServerFirst is the client's check of server-first, made before it derives or answers: the
// attributes are exactly r, s, i, k, l in that order, the combined nonce starts with the client's
// own c-nonce and adds at least 24 printable characters, the salt is canonical base64, the numbers
// canonical decimal, and the work factor and salt length lie inside the window.
func ParseServerFirst(message []byte, clientNonce string) (ServerFirst, error) {
	attributes := strings.Split(string(message), ",")
	if len(attributes) > 0 && strings.HasPrefix(attributes[0], "e=") {
		return ServerFirst{}, grammarf("the server-first message is an error attribute; hoardDB refuses a login with OpAuthFail, never with e=")
	}
	names := []string{"r=", "s=", "i=", "k=", "l="}
	if len(attributes) != len(names) {
		return ServerFirst{}, grammarf("the server-first message has %d attributes and it has exactly five, r, s, i, k, l", len(attributes))
	}
	values := make([]string, len(names))
	for i, name := range names {
		attributeValue, ok := strings.CutPrefix(attributes[i], name)
		if !ok {
			return ServerFirst{}, grammarf("the server-first message's attribute %d is not %s (the order is r, s, i, k, l)", i+1, name)
		}
		values[i] = attributeValue
	}
	combinedNonce := values[0]
	serverNonce, ok := strings.CutPrefix(combinedNonce, clientNonce)
	if !ok {
		return ServerFirst{}, grammarf("the server-first nonce does not start with this client's nonce")
	}
	if len(serverNonce) < MinServerNonceLen || !isPrintable(serverNonce) {
		return ServerFirst{}, grammarf("the server's part of the nonce is %d characters and it is at least %d printable characters without ','", len(serverNonce), MinServerNonceLen)
	}
	salt, err := decodeStrictBase64("the salt", values[1])
	if err != nil {
		return ServerFirst{}, err
	}
	iterations, err := parseCanonicalUint("i", values[2], 32)
	if err != nil {
		return ServerFirst{}, err
	}
	memoryKiB, err := parseCanonicalUint("k", values[3], 32)
	if err != nil {
		return ServerFirst{}, err
	}
	parallelism, err := parseCanonicalUint("l", values[4], 8)
	if err != nil {
		return ServerFirst{}, err
	}
	params := Params{Iterations: uint32(iterations), MemoryKiB: uint32(memoryKiB), Parallelism: uint8(parallelism)}
	if violation := WindowViolation(params, len(salt)); violation != "" {
		return ServerFirst{}, grammarf("the challenge lies outside the window a client derives in: %s", violation)
	}
	return ServerFirst{Nonce: combinedNonce, Salt: salt, Params: params}, nil
}

// ClientFinalWithoutProof is "c=biws,r=" combined nonce: the third part of AuthMessage.
func ClientFinalWithoutProof(combinedNonce string) string {
	return "c=" + channelBindingNone + ",r=" + combinedNonce
}

// EncodeClientFinal builds client-final: ClientFinalWithoutProof ",p=" base64(ClientProof).
func EncodeClientFinal(combinedNonce string, proof [KeyLen]byte) string {
	return ClientFinalWithoutProof(combinedNonce) + ",p=" + base64.StdEncoding.EncodeToString(proof[:])
}

// ParseClientFinal parses client-final: exactly c=biws, r= and p= in that order, the proof
// canonical base64 of 32 bytes. Comparing the nonce with the one sent is the server's job.
func ParseClientFinal(message []byte) (ClientFinal, error) {
	attributes := strings.Split(string(message), ",")
	if len(attributes) != 3 {
		return ClientFinal{}, grammarf("the client-final message has %d attributes and it has exactly three, c, r, p", len(attributes))
	}
	binding, ok := strings.CutPrefix(attributes[0], "c=")
	if !ok {
		return ClientFinal{}, grammarf("the client-final message's first attribute is not c=")
	}
	if binding != channelBindingNone {
		return ClientFinal{}, grammarf("the client-final message asks for channel binding (c=%s); hoardDB takes only c=%s", binding, channelBindingNone)
	}
	nonce, ok := strings.CutPrefix(attributes[1], "r=")
	if !ok {
		return ClientFinal{}, grammarf("the client-final message's second attribute is not r=")
	}
	if nonce == "" || !isPrintable(nonce) {
		return ClientFinal{}, grammarf("the client-final nonce is empty or holds a character other than printable ASCII without ','")
	}
	proofText, ok := strings.CutPrefix(attributes[2], "p=")
	if !ok {
		return ClientFinal{}, grammarf("the client-final message's third attribute is not p=")
	}
	proof, err := decodeKey("the proof", proofText)
	if err != nil {
		return ClientFinal{}, err
	}
	return ClientFinal{Nonce: nonce, Proof: proof}, nil
}

// EncodeServerFinal builds server-final: "v=" base64(ServerSignature).
func EncodeServerFinal(signature [KeyLen]byte) string {
	return "v=" + base64.StdEncoding.EncodeToString(signature[:])
}

// ParseServerFinal parses server-final and returns the ServerSignature it carries; checking it is
// CheckServerSignature's job.
func ParseServerFinal(message []byte) ([KeyLen]byte, error) {
	signatureText, ok := strings.CutPrefix(string(message), "v=")
	if !ok {
		return [KeyLen]byte{}, grammarf("the server-final message does not start with v=")
	}
	return decodeKey("the server signature", signatureText)
}

// AuthMessage is client-first-bare "," server-first "," client-final-without-proof, from the bytes
// as sent and received.
func AuthMessage(clientFirstBare, serverFirst []byte, combinedNonce string) []byte {
	finalWithoutProof := ClientFinalWithoutProof(combinedNonce)
	authMessage := make([]byte, 0, len(clientFirstBare)+len(serverFirst)+len(finalWithoutProof)+2)
	authMessage = append(authMessage, clientFirstBare...)
	authMessage = append(authMessage, ',')
	authMessage = append(authMessage, serverFirst...)
	authMessage = append(authMessage, ',')
	return append(authMessage, finalWithoutProof...)
}

// decodeStrictBase64 takes standard padded base64 with one text per value: Strict refuses non-zero
// padding bits, and the re-encoding comparison refuses the CR and LF Strict still skips.
func decodeStrictBase64(what, text string) ([]byte, error) {
	decoded, err := base64.StdEncoding.Strict().DecodeString(text)
	if err != nil || base64.StdEncoding.EncodeToString(decoded) != text {
		return nil, grammarf("%s is not canonical standard base64 with padding", what)
	}
	return decoded, nil
}

func decodeKey(what, text string) ([KeyLen]byte, error) {
	decoded, err := decodeStrictBase64(what, text)
	if err != nil {
		return [KeyLen]byte{}, err
	}
	if len(decoded) != KeyLen {
		return [KeyLen]byte{}, grammarf("%s is %d bytes and it is exactly %d", what, len(decoded), KeyLen)
	}
	return [KeyLen]byte(decoded), nil
}

// parseCanonicalUint takes decimal digits with no sign and no leading zero, so one number has one
// text.
func parseCanonicalUint(attribute, text string, bitSize int) (uint64, error) {
	if text == "" || (len(text) > 1 && text[0] == '0') || strings.IndexFunc(text, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return 0, grammarf("%s=%q is not a canonical decimal number", attribute, text)
	}
	number, err := strconv.ParseUint(text, 10, bitSize)
	if err != nil {
		return 0, grammarf("%s=%s does not fit in %d bits", attribute, text, bitSize)
	}
	return number, nil
}
