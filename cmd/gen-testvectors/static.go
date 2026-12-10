package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// frameVectors are the codec-only vectors: frames built by the server's own
// encoder, each checked against the server's own decoder.
func frameVectors() ([]vector, error) {
	getPayload, err := bson.Marshal(wireFindRequest{Database: "v000", Bucket: "users", Key: "ada"})
	if err != nil {
		return nil, fmt.Errorf("encoding the frame vectors' payload: %w", err)
	}
	accept := []struct {
		name  string
		frame *transport.Frame
		notes string
	}{
		{"frame: an empty payload", transport.NewFrameWithID(transport.OpPing, fixedRequestID(1), nil),
			"The smallest frame: length 17 (opcode and request ID, no payload)."},
		{"frame: a BSON payload", transport.NewFrameWithID(transport.OpGet, fixedRequestID(2), getPayload),
			"Length counts opcode, request ID and payload, little-endian; not the version byte or itself."},
		{"frame: a zero request ID", transport.NewFrameWithID(transport.OpError, [transport.RequestIDLen]byte{}, nil),
			"An all-zero request ID is legal on the wire; the server uses it only for connection-level refusals."},
	}
	var vectors []vector
	for _, frameCase := range accept {
		encoded := frameCase.frame.Encode()
		decoded, err := transport.DecodeFrame(bytes.NewReader(encoded))
		if err != nil {
			return nil, fmt.Errorf("%s: the server's decoder refuses its own frame: %w", frameCase.name, err)
		}
		version := decoded.Version
		opcode := uint8(decoded.Opcode)
		vectors = append(vectors, vector{
			Name: frameCase.name, Group: "frame", Kind: "frame", Status: "frozen", Notes: frameCase.notes,
			FrameHex: hex.EncodeToString(encoded),
			FrameExpect: &frameExpect{
				Result: "accept", Version: &version, Length: binary.LittleEndian.Uint32(encoded[1:5]), Opcode: &opcode,
				RequestIDHex: hex.EncodeToString(decoded.RequestID[:]), PayloadHex: hex.EncodeToString(decoded.Payload),
			},
		})
	}

	header := func(version byte, length uint32) []byte {
		raw := make([]byte, transport.FrameHeaderSize)
		raw[0] = version
		binary.LittleEndian.PutUint32(raw[1:5], length)
		raw[5] = byte(transport.OpGet)
		id := fixedRequestID(3)
		copy(raw[6:], id[:])
		return raw
	}
	truncated := append(header(transport.ProtocolVersion, 1+transport.RequestIDLen+10), 0x01, 0x02)
	refuse := []struct {
		name, because, notes string
		raw                  []byte
	}{
		{"frame refused: length under 17", "length-too-small", "A length that cannot hold the opcode and request ID.",
			header(transport.ProtocolVersion, 16)},
		{"frame refused: length over 32 MiB", "length-too-large",
			"33,554,433: one byte over the cap. A decoder refuses it from the 5-byte prefix, before allocating the body.",
			header(transport.ProtocolVersion, transport.MaxFrameLength+1)},
		{"frame refused: version 2", "bad-version", "The version byte must be 1.", header(2, 1+transport.RequestIDLen)},
		{"frame refused: truncated body", "truncated", "The length promises 10 payload bytes and the stream ends after 2.", truncated},
	}
	for _, frameCase := range refuse {
		if _, err := transport.DecodeFrame(bufio.NewReader(bytes.NewReader(frameCase.raw))); err == nil {
			return nil, fmt.Errorf("%s: the server's decoder accepts it", frameCase.name)
		}
		vectors = append(vectors, vector{
			Name: frameCase.name, Group: "frame", Kind: "frame", Status: "frozen", Notes: frameCase.notes,
			FrameHex:    hex.EncodeToString(frameCase.raw),
			FrameExpect: &frameExpect{Result: "refuse", RefuseBecause: frameCase.because},
		})
	}
	return vectors, nil
}

// decodeVector builds a decode vector from a frame the wire structs and the
// server's encoder produce.
func decodeVector(name, notes string, frame *transport.Frame, expect frameExpect) vector {
	return vector{
		Name: name, Group: "decode", Kind: "decode", Status: "frozen", Notes: notes,
		FrameHex: hex.EncodeToString(frame.Encode()), FrameExpect: &expect,
	}
}

func intPointer(value int) *int { return &value }

// decodeVectors are the answers a test cannot provoke on demand, built with
// the local wire structs (staticwire.go) and the server's encoder. The
// "retained_bytes absent" row was captured once from the retired
// single-engine SCAN; its frame is rebuilt here from the wire struct and the
// captured message, byte for byte (a scan over one 1.5 MB document under a
// 1 MiB ceiling), because the published row is frozen and no ring opcode
// refuses the same way.
func decodeVectors() ([]vector, error) {
	encode := func(value any) ([]byte, error) {
		encoded, err := bson.Marshal(value)
		if err != nil {
			return nil, fmt.Errorf("encoding a decode vector: %w", err)
		}
		return encoded, nil
	}
	firstElementRefusal, err := encode(wireError{
		Code: int(transport.ErrResultTooLarge),
		Message: "find() on v900.big would return more than 1 MiB (stopped at 0.0 MiB after 0 documents, limit 100). " +
			"Ask for fewer documents per request \u2014 {limit: 1000} and page with skip \u2014 or add a projection to return fewer fields. " +
			"The ceiling is HOARDDB_QUERY_MAX_RESULT_BYTES (1 MiB).",
		MaxResultBytes: 1 << 20,
	})
	if err != nil {
		return nil, err
	}
	firstElement := transport.NewFrameWithID(transport.OpError, fixedRequestID(9002), firstElementRefusal)
	codeZero, err := encode(wireError{Code: 0, Message: "an error frame whose code was never set"})
	if err != nil {
		return nil, err
	}
	noCode, err := encode(struct {
		Message string `bson:"message"`
	}{"an error frame with no code at all"})
	if err != nil {
		return nil, err
	}
	unknownCode, err := encode(wireError{Code: 0x63, Message: "a code this driver does not know"})
	if err != nil {
		return nil, err
	}
	resultTooLarge, err := encode(wireError{
		Code: int(transport.ErrResultTooLarge), Message: "this query's result is larger than the node holds for one answer",
		MaxResultBytes: 16 << 20, RetainedBytes: 16<<20 + 4096,
	})
	if err != nil {
		return nil, err
	}
	retiredReasons := make([][]byte, 3)
	for index := range retiredReasons {
		if retiredReasons[index], err = encode(wireAuthFail{Reason: uint8(index + 2)}); err != nil {
			return nil, err
		}
	}
	exchangeRefused, err := encode(wireAuthFail{Reason: uint8(transport.AuthFailExchange),
		Message: "the login exchange was refused: the AUTH frame carries a password. hoardDB logs in with a challenge-response " +
			"exchange (scram-argon2id) and never takes a password or token at login; use hoarddb-go or the hoarddb CLI of this version"})
	if err != nil {
		return nil, err
	}
	configMissing, err := encode(wireAuthFail{
		Reason:  uint8(transport.AuthFailInternal),
		Message: "this node has no auth config yet; it is waiting for the cluster master to send it — retry shortly",
	})
	if err != nil {
		return nil, err
	}
	id := fixedRequestID(9000)
	zero := [transport.RequestIDLen]byte{}
	return []vector{
		decodeVector("error with code 0", "Code 0 on an ERROR frame is INTERNAL, never success.",
			transport.NewFrameWithID(transport.OpError, id, codeZero),
			frameExpect{Result: "error", Code: intPointer(0), Name: "INTERNAL", RequestIDZero: boolPointer(false), ConnectionFatal: boolPointer(false)}),
		decodeVector("error with no code", "No code on an ERROR frame is INTERNAL, never success.",
			transport.NewFrameWithID(transport.OpError, id, noCode),
			frameExpect{Result: "error", Code: intPointer(0), Name: "INTERNAL", RequestIDZero: boolPointer(false), ConnectionFatal: boolPointer(false)}),
		decodeVector("error with a code the driver does not know", "Kept as UNKNOWN(99) with the message, and treated like INTERNAL.",
			transport.NewFrameWithID(transport.OpError, id, unknownCode),
			frameExpect{Result: "error", Code: intPointer(0x63), Name: "UNKNOWN(99)", RequestIDZero: boolPointer(false), ConnectionFatal: boolPointer(false)}),
		decodeVector("result too large with its two numbers",
			"max_result_bytes and retained_bytes (a lower bound) come only with RESULT_TOO_LARGE; the connection is unaffected. "+
				"The live capture is the vector \"a query over the result ceiling\".",
			transport.NewFrameWithID(transport.OpError, id, resultTooLarge),
			frameExpect{Result: "error", Code: intPointer(int(transport.ErrResultTooLarge)), Name: "RESULT_TOO_LARGE", RequestIDZero: boolPointer(false), ConnectionFatal: boolPointer(false)}),
		liveDecodeAnswer("result too large with retained_bytes absent",
			"Captured live with HOARDDB_QUERY_MAX_RESULT_BYTES=1048576 over one document of 1.5 MB: the first result alone is "+
				"over the ceiling, so nothing was retained and the server sends no retained_bytes (it does not send a zero), which a "+
				"driver reads as 0. max_result_bytes is present, and the connection is unaffected.",
			firstElement, transport.ErrResultTooLarge),
		decodeVector("auth refused with an empty payload", "An empty AUTH_FAIL, which older servers send, is CREDENTIALS.",
			transport.NewFrameWithID(transport.OpAuthFail, id, nil),
			frameExpect{Result: "auth_fail", AuthFailReason: intPointer(int(transport.AuthFailCredentials)), Name: "CREDENTIALS", RequestIDZero: boolPointer(false)}),
		decodeVector("auth refused: unknown reason 2",
			"Reasons 2 to 4 were the resumption-token refusals, retired with tokens and never reassigned. A driver reports a "+
				"reason it does not know as a refusal with its number and the server's message, never as a credential failure.",
			transport.NewFrameWithID(transport.OpAuthFail, id, retiredReasons[0]),
			frameExpect{Result: "auth_fail", AuthFailReason: intPointer(2), Name: "UNKNOWN(2)", RequestIDZero: boolPointer(false)}),
		decodeVector("auth refused: unknown reason 3", "A retired reason, as reason 2.",
			transport.NewFrameWithID(transport.OpAuthFail, id, retiredReasons[1]),
			frameExpect{Result: "auth_fail", AuthFailReason: intPointer(3), Name: "UNKNOWN(3)", RequestIDZero: boolPointer(false)}),
		decodeVector("auth refused: unknown reason 4", "A retired reason, as reason 2.",
			transport.NewFrameWithID(transport.OpAuthFail, id, retiredReasons[2]),
			frameExpect{Result: "auth_fail", AuthFailReason: intPointer(4), Name: "UNKNOWN(4)", RequestIDZero: boolPointer(false)}),
		decodeVector("auth refused: exchange",
			"Reason 9: the login exchange broke a rule (a frame out of order, a malformed message, a password or token sent). "+
				"It ends the login: the same client would break the same rule again. Message of server/auth_exchange.go:exchangeRefusal.",
			transport.NewFrameWithID(transport.OpAuthFail, id, exchangeRefused),
			frameExpect{Result: "auth_fail", AuthFailReason: intPointer(int(transport.AuthFailExchange)), Name: "EXCHANGE", RequestIDZero: boolPointer(false)}),
		decodeVector("auth refused: internal",
			"Reason 8: the server could not check the login, here a cluster node that has not received its user configuration. "+
				"Not a credential failure; retry on another node or after a short wait. A member that is behind on the cluster's user changes "+
				"answers with this reason and the message of server/auth_users_current.go:usersCurrentRefusal.",
			transport.NewFrameWithID(transport.OpAuthFail, id, configMissing),
			frameExpect{Result: "auth_fail", AuthFailReason: intPointer(int(transport.AuthFailInternal)), Name: "INTERNAL", RequestIDZero: boolPointer(false)}),
		decodeVector("error frame with a zero request ID and no payload fields", "A refusal is read as the answer to whatever was in flight.",
			transport.NewFrameWithID(transport.OpError, zero, codeZero),
			frameExpect{Result: "error", Code: intPointer(0), Name: "INTERNAL", RequestIDZero: boolPointer(true), ConnectionFatal: boolPointer(true)}),
	}, nil
}

// liveDecodeVectors are connection-level answers captured from a running
// server: they answer no request, so they are decode vectors.
func (g *generation) liveDecodeVectors(ctx context.Context) ([]vector, error) {
	var vectors []vector

	// ALPN: a client that offers none is refused with a zero request ID.
	single, release, err := g.target(ctx, exchangeCase{server: "single"})
	if err != nil {
		return nil, err
	}
	defer release()
	refusal, err := g.captureConnectionRefusal(ctx, single, func(cfg *tls.Config) { cfg.NextProtos = nil }, nil)
	if err != nil {
		return nil, fmt.Errorf("capturing the ALPN refusal: %w", err)
	}
	vectors = append(vectors, liveDecode("connection refused: no ALPN offered",
		"Captured live: a client that offers no ALPN completes TLS and receives this, then the connection closes.",
		refusal, transport.ErrUnsupportedVersion))

	// OVERLOADED: the per-address cap is full.
	overloaded, releaseOverloaded, err := g.target(ctx, exchangeCase{server: "overload", fresh: true})
	if err != nil {
		return nil, err
	}
	defer releaseOverloaded()
	holder, err := holdTheOnlyConnection(ctx, overloaded)
	if err != nil {
		return nil, err
	}
	defer holder.close()
	refusal, err = g.captureConnectionRefusal(ctx, overloaded, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("capturing the OVERLOADED refusal: %w", err)
	}
	overload := liveDecode("connection refused: overloaded",
		"Captured live with HOARDDB_TCP_MAX_CONNS_PER_IP=1 and one connection held: the refusal carries a zero request "+
			"ID and the connection closes. Not fatal to a pool: back off that one dial.",
		refusal, transport.ErrOverloaded)
	overload.ServerEnv = profiles["overload"].env
	vectors = append(vectors, overload)

	// A request over 32 MiB, before AUTH: answered by its request ID, then closed.
	oversizeID := fixedRequestID(9001)
	header := make([]byte, transport.FrameHeaderSize)
	header[0] = transport.ProtocolVersion
	binary.LittleEndian.PutUint32(header[1:5], 3*transport.MaxFrameLength)
	header[5] = byte(transport.OpRingList)
	copy(header[6:], oversizeID[:])
	answer, err := g.captureConnectionRefusal(ctx, single, nil, header)
	if err != nil {
		return nil, fmt.Errorf("capturing the oversize answer: %w", err)
	}
	oversize := liveDecode("an oversize request is answered by its request ID",
		"Captured live: request_header_hex is a RING_LIST header whose length word is 96 MiB, sent before AUTH with no "+
			"body. The server answers INVALID_ARGUMENT echoing the request ID, naming the size, the 32 MiB limit and "+
			"the remedy, then closes (before AUTH, or over 64 MiB). A driver refuses such a frame itself, before writing it.",
		answer, transport.ErrInvalidArgument)
	oversize.RequestHeaderHex = hex.EncodeToString(header)
	oversize.FrameExpect.RequestIDZero = boolPointer(false)
	oversize.FrameExpect.MessageContains = []string{"over the 32 MiB frame limit"}
	vectors = append(vectors, oversize)
	return vectors, nil
}

// liveDecodeAnswer makes a decode vector of a captured answer to a request.
// The connection stays open after it, unlike a connection-level refusal's.
func liveDecodeAnswer(name, notes string, frame *transport.Frame, code transport.ErrorCode) vector {
	answer := liveDecode(name, notes, frame, code)
	answer.FrameExpect.ConnectionFatal = boolPointer(false)
	return answer
}

// holdTheOnlyConnection dials target and logs in on the one connection its
// per-address cap of 1 allows. The readiness PING's connection is closed by
// this client before the server has given its place back, and the server
// counts a connection from the moment it accepts it, so the first dial can be
// refused by that cap; it is retried for up to 5 s.
func holdTheOnlyConnection(ctx context.Context, target endpoint) (*wireConn, error) {
	deadline := time.Now().Add(5 * time.Second)
	for {
		conn, err := dial(ctx, target)
		if err != nil {
			return nil, err
		}
		err = conn.authenticate()
		if err == nil {
			return conn, nil
		}
		conn.close()
		if !strings.Contains(err.Error(), "HOARDDB_TCP_MAX_CONNS_PER_IP") || time.Now().After(deadline) {
			return nil, fmt.Errorf("holding the one allowed connection: %w", err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// liveDecode makes a decode vector of a captured refusal frame.
func liveDecode(name, notes string, frame *transport.Frame, code transport.ErrorCode) vector {
	return vector{
		Name: name, Group: "decode", Kind: "decode", Status: "frozen", Notes: notes,
		FrameHex: hex.EncodeToString(frame.Encode()),
		FrameExpect: &frameExpect{
			Result: "error", Code: intPointer(int(code)), Name: code.String(),
			RequestIDZero: boolPointer(frame.RequestID == [transport.RequestIDLen]byte{}), ConnectionFatal: boolPointer(true),
		},
	}
}

// captureConnectionRefusal dials (with an optional change to the client's TLS
// config), optionally writes raw bytes, and reads the one frame the server
// sends before closing. The frame's payload is normalised like an answer.
func (g *generation) captureConnectionRefusal(ctx context.Context, target endpoint, adjust func(*tls.Config), write []byte) (*transport.Frame, error) {
	tlsCfg, err := transport.MakeClientTLSConfig("", "", transport.TrustPolicy{Expected: []string{target.fingerprint}}, target.driverAddr)
	if err != nil {
		return nil, err
	}
	if adjust != nil {
		adjust(tlsCfg)
	}
	dialer := &tls.Dialer{Config: tlsCfg}
	raw, err := dialer.DialContext(ctx, "tcp", target.driverAddr)
	if err != nil {
		return nil, fmt.Errorf("dialling %s: %w", target.name, err)
	}
	conn := raw.(*tls.Conn)
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return nil, err
	}
	if write != nil {
		if _, err := conn.Write(write); err != nil {
			return nil, fmt.Errorf("writing: %w", err)
		}
	}
	frame, err := transport.DecodeFrame(bufio.NewReader(conn))
	if err != nil {
		return nil, fmt.Errorf("reading the refusal: %w", err)
	}
	if frame.Opcode != transport.OpError {
		return nil, fmt.Errorf("expected an ERROR frame, got %s: %s", frame.Opcode, describePayload(frame.Payload))
	}
	norm, err := normaliseAnswer(frame.Payload, normaliseRules{replacer: g.replacer(), sortTop: mapEncodedError(frame.Payload)})
	if err != nil {
		return nil, err
	}
	frame.Payload = norm.payload
	return frame, nil
}

// trustVectors are the fingerprint and known_servers vectors: fixed keys and
// certificates, fingerprinted by the server's own function, and
// known_servers texts loaded by the server's own loader.
func trustVectors(workDir string) ([]vector, error) {
	var vectors []vector
	keys := make([]nodeKey, 0, 2)
	for _, seed := range []byte{0x21, 0x22} {
		key, err := newNodeKey(seed)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
		block, _ := pem.Decode(key.certPEM)
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parsing the trust certificate: %w", err)
		}
		fromCertificate := transport.Fingerprint(certificate.PublicKey.(ed25519.PublicKey))
		if fromCertificate != key.fingerprint() {
			return nil, fmt.Errorf("the certificate's fingerprint %s differs from the key's %s", fromCertificate, key.fingerprint())
		}
		vectors = append(vectors, vector{
			Name: fmt.Sprintf("fingerprint of key %d", len(keys)), Group: "trust", Kind: "trust", Status: "frozen",
			Notes: "SHA256: and the lowercase hex of SHA-256 over the raw 32-byte ed25519 public key (the last 32 bytes " +
				"of the certificate's SubjectPublicKeyInfo), from the key and from the certificate alike.",
			PublicKeyHex: hex.EncodeToString(key.public), CertificatePEM: string(key.certPEM), Fingerprint: key.fingerprint(),
		})
	}
	first, second := hex.EncodeToString(keys[0].public), hex.EncodeToString(keys[1].public)
	files := []struct{ name, text string }{
		{"known_servers: one server", "127.0.0.1:7433 " + first + "\n"},
		{"known_servers: comments and blank lines", "# trusted with the hoardDB command-line tool\n\n127.0.0.1:7433 " + first + "\n\n# another\ndb.internal:7433 " + second + "\n"},
		{"known_servers: malformed lines are skipped", "127.0.0.1:7433\n127.0.0.1:7434 not-hex\n127.0.0.1:7435 " + first[:62] + "\n127.0.0.1:7436 " + second + "\n"},
		{"known_servers: an IPv6 host", "[::1]:7433 " + first + "\n"},
		{"known_servers: the same key twice for one host", "127.0.0.1:7433 " + first + "\n127.0.0.1:7433 " + first + "\n"},
		{"known_servers: two keys for one host", "127.0.0.1:7433 " + first + "\n127.0.0.1:7433 " + second + "\n"},
		{"known_servers: text after the key", "127.0.0.1:7433 " + first + " added 2026-10-05\n"},
	}
	for index, file := range files {
		path := filepath.Join(workDir, fmt.Sprintf("known_servers_%d", index))
		if err := os.WriteFile(path, []byte(file.text), 0o600); err != nil {
			return nil, fmt.Errorf("writing %s: %w", path, err)
		}
		knownCase := &knownServersCase{FileText: file.text}
		loaded, err := transport.NewKnownServers(path)
		if err != nil {
			knownCase.ErrorContains = "records two different keys"
			if !strings.Contains(err.Error(), knownCase.ErrorContains) {
				return nil, fmt.Errorf("%s: the loader refused it with %q", file.name, err)
			}
		} else {
			knownCase.Entries = knownEntries(loaded, file.text, keys)
		}
		vectors = append(vectors, vector{
			Name: file.name, Group: "trust", Kind: "trust", Status: "frozen",
			Notes:        "Loaded by the server's own known_servers reader; entries map host:port to the raw key's hex.",
			KnownServers: knownCase,
		})
	}
	return vectors, nil
}

// knownEntries asks the loaded store which candidate host holds which
// candidate key: the store does not list itself.
func knownEntries(loaded *transport.KnownServers, text string, keys []nodeKey) map[string]string {
	entries := make(map[string]string)
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		host := fields[0]
		for _, key := range keys {
			if loaded.IsKnown(host, key.public) {
				entries[host] = hex.EncodeToString(key.public)
			}
		}
	}
	return entries
}
