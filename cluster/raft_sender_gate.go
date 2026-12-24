package cluster

import (
	"bufio"
	"fmt"
	"io"

	"github.com/hashicorp/go-msgpack/v2/codec"
	hraft "github.com/hashicorp/raft"
)

// The library's request types, as its network transport writes them before each request
// (hashicorp/raft net_transport.go; the constants are unexported there).
const (
	raftRPCAppendEntries   = 0
	raftRPCRequestVote     = 1
	raftRPCInstallSnapshot = 2
	raftRPCTimeoutNow      = 3
	raftRPCRequestPreVote  = 4
)

// gateBufferKeep is the largest request buffer a connection keeps between requests; a larger one,
// left by a big AppendEntries batch, is dropped so an idle connection does not pin it.
const gateBufferKeep = 1 << 20

// raftRequestHeader is the part of every library request the gate reads. RPCHeader is embedded,
// as it is in the library's request types, so the codec reads its fields from the same map; Size
// is the InstallSnapshot request's count of raw snapshot bytes that follow it.
type raftRequestHeader struct {
	hraft.RPCHeader
	Size int64
}

// senderGate stands between an admitted Raft connection and the library. It reads each request
// before the library does and lets it through only when its header names the member the
// connection was admitted for. The library takes the sender from the header (and answers a
// heartbeat on a fast path that never reaches the transport's consumer), so without this a member
// could speak for another member over its own connection.
type senderGate struct {
	admittedAs string
	captured   *capturingReader
	decoder    *codec.Decoder
	// held is the checked request not yet handed to the library; snapshot counts the raw snapshot
	// bytes after an InstallSnapshot request, which pass unread.
	held     []byte
	snapshot int64
	// refused is the error every later read returns once a request was refused.
	refused error
}

func newSenderGate(src io.Reader, admittedAs string) *senderGate {
	captured := &capturingReader{src: bufio.NewReader(src)}
	return &senderGate{admittedAs: admittedAs, captured: captured, decoder: codec.NewDecoder(captured, &codec.MsgpackHandle{})}
}

// Read hands the library the bytes of requests already checked, checking the next one first.
func (g *senderGate) Read(p []byte) (int, error) {
	if g.refused != nil {
		return 0, g.refused
	}
	if len(g.held) == 0 && g.snapshot > 0 {
		if int64(len(p)) > g.snapshot {
			p = p[:g.snapshot]
		}
		n, err := g.captured.src.Read(p)
		g.snapshot -= int64(n)
		return n, err
	}
	if len(g.held) == 0 {
		if err := g.next(); err != nil {
			return 0, err
		}
	}
	n := copy(p, g.held)
	g.held = g.held[n:]
	if len(g.held) == 0 {
		g.captured.reset()
	}
	return n, nil
}

// next reads one whole request (its type byte and the encoded request) and checks its header.
func (g *senderGate) next() error {
	kind, err := g.captured.ReadByte()
	if err != nil {
		return err // io.EOF when the peer closes between requests, which the library expects
	}
	switch kind {
	case raftRPCAppendEntries, raftRPCRequestVote, raftRPCInstallSnapshot, raftRPCTimeoutNow, raftRPCRequestPreVote:
	default:
		return fmt.Errorf("raft connection admitted for member %q sent request type %d, which this node does not serve; the connection was closed", g.admittedAs, kind)
	}
	var header raftRequestHeader
	if err := g.decoder.Decode(&header); err != nil {
		return fmt.Errorf("read a raft request from member %q: %w", g.admittedAs, err)
	}
	if named := string(header.ID); named != g.admittedAs {
		g.refused = fmt.Errorf("refused a raft request naming member %q on the connection admitted for member %q, and closed the connection: "+
			"a raft connection speaks only for the member whose key opened it. If %s runs a build of hoardDB, run 'nodes' and check that its node id is %s",
			named, g.admittedAs, g.admittedAs, g.admittedAs)
		return g.refused
	}
	if kind == raftRPCInstallSnapshot {
		g.snapshot = header.Size
	}
	g.held = g.captured.seen
	return nil
}

// capturingReader records every byte read through it, so a request the gate decoded can be handed
// on unchanged. It is a ByteScanner, so the codec reads exactly the request and no further, as the
// library's own decoder does over its buffered reader.
type capturingReader struct {
	src  *bufio.Reader
	seen []byte
}

func (c *capturingReader) Read(p []byte) (int, error) {
	n, err := c.src.Read(p)
	c.seen = append(c.seen, p[:n]...)
	return n, err
}

func (c *capturingReader) ReadByte() (byte, error) {
	b, err := c.src.ReadByte()
	if err == nil {
		c.seen = append(c.seen, b)
	}
	return b, err
}

func (c *capturingReader) UnreadByte() error {
	if err := c.src.UnreadByte(); err != nil {
		return fmt.Errorf("unread a raft request byte: %w", err)
	}
	c.seen = c.seen[:len(c.seen)-1]
	return nil
}

// reset empties the record once the library has every byte of it.
func (c *capturingReader) reset() {
	if cap(c.seen) > gateBufferKeep {
		c.seen = nil
		return
	}
	c.seen = c.seen[:0]
}
