package cluster

import (
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"

	"github.com/hoarddb/hoarddb-server/transport"
)

func voter(id string) hraft.Server {
	return hraft.Server{ID: hraft.ServerID(id), Address: hraft.ServerAddress(id + ":1"), Suffrage: hraft.Voter}
}

func serverIDs(servers []hraft.Server) string {
	ids := make([]string, 0, len(servers))
	for _, server := range servers {
		ids = append(ids, string(server.ID))
	}
	return strings.Join(ids, " ")
}

// TestAHandoverAsksTheVotersThatAreNotGoneFirst: the order a handover tries the voters in. The
// node itself and a nonvoter are never targets; a voter the committed state holds down, dead or
// removed, or does not know, comes after every voter it does not, and each group keeps the
// configuration's order.
func TestAHandoverAsksTheVotersThatAreNotGoneFirst(t *testing.T) {
	member := func(id string, state MemberState) Member { return Member{ID: id, State: state} }
	cases := []struct {
		name    string
		servers []hraft.Server
		members []Member
		want    string
	}{
		{"every voter is active", []hraft.Server{voter("n1"), voter("n2"), voter("n3")},
			[]Member{member("n1", MemberActive), member("n2", MemberActive), member("n3", MemberActive)}, "n2 n3"},
		{"a down voter goes last", []hraft.Server{voter("n1"), voter("n2"), voter("n3")},
			[]Member{member("n1", MemberActive), member("n2", MemberDown), member("n3", MemberActive)}, "n3 n2"},
		{"a dead voter goes last", []hraft.Server{voter("n2"), voter("n3"), voter("n4"), voter("n1")},
			[]Member{member("n1", MemberActive), member("n2", MemberDead), member("n3", MemberActive), member("n4", MemberActive)}, "n3 n4 n2"},
		{"a removed voter and one with no member row go last, in the configuration's order", []hraft.Server{voter("n1"), voter("n2"), voter("n5"), voter("n3")},
			[]Member{member("n1", MemberActive), member("n2", MemberRemoved), member("n3", MemberActive)}, "n3 n2 n5"},
		{"a nonvoter is never a target", []hraft.Server{voter("n1"), {ID: "w1", Address: "w1:1", Suffrage: hraft.Nonvoter}, voter("n2")},
			[]Member{member("n1", MemberActive), member("w1", MemberActive), member("n2", MemberActive)}, "n2"},
		{"a lone voter has no target", []hraft.Server{voter("n1")}, []Member{member("n1", MemberActive)}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := serverIDs(handOverOrder(hraft.Configuration{Servers: tc.servers}, ClusterState{Members: tc.members}, "n1"))
			if got != tc.want {
				t.Errorf("handover order = %q, want %q", got, tc.want)
			}
		})
	}
}

// scriptedSteps stands in for the library and the stream layer: each voter's transfer answers
// with the next error of its script and repeats the last one.
type scriptedSteps struct {
	silent    map[string]bool
	transfers map[string][]error
	asked     []string
	released  []string
}

func (s *scriptedSteps) steps() handOverSteps {
	return handOverSteps{
		answers: func(target hraft.Server, _ time.Duration) error {
			if s.silent[string(target.ID)] {
				return errors.New("no answer")
			}
			return nil
		},
		transfer: func(target hraft.Server) error {
			id := string(target.ID)
			s.asked = append(s.asked, id)
			script := s.transfers[id]
			if len(script) > 1 {
				s.transfers[id] = script[1:]
			}
			return script[0]
		},
		release: func(target hraft.Server) { s.released = append(s.released, string(target.ID)) },
	}
}

// TestAHandoverReadsTheLibrarysRefusals: what a handover does with each answer of the library.
// The node under test is a lone leader, so no other leader ever appears and every case ends
// either by itself or with every target refused.
func TestAHandoverReadsTheLibrarysRefusals(t *testing.T) {
	r := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	refused := errors.New("the target is behind")
	cases := []struct {
		name         string
		script       scriptedSteps
		wantAsked    string
		wantReleased string
		wantErr      string
	}{
		{"leadership that moved by itself ends the handover without an error and asks nobody else",
			scriptedSteps{transfers: map[string][]error{"n2": {hraft.ErrNotLeader}, "n3": {refused}}}, "n2", "", ""},
		{"a full queue is offered once more, then it is that voter's refusal",
			scriptedSteps{transfers: map[string][]error{"n2": {hraft.ErrEnqueueTimeout}, "n3": {refused}}}, "n2 n2 n3", "n2 n3", "to n2: timed out enqueuing operation"},
		{"a full queue that clears is one transfer",
			scriptedSteps{transfers: map[string][]error{"n2": {hraft.ErrEnqueueTimeout, refused}, "n3": {refused}}}, "n2 n2 n3", "n2 n3", "to n2: the target is behind"},
		{"a transfer still in flight is waited out, not counted against the voter",
			scriptedSteps{transfers: map[string][]error{"n2": {refused}, "n3": {hraft.ErrLeadershipTransferInProgress, hraft.ErrLeadershipTransferInProgress, refused}}}, "n2 n3 n3 n3", "n2 n3", "to n3: the target is behind"},
		{"a voter that does not answer a connection is not asked",
			scriptedSteps{silent: map[string]bool{"n2": true}, transfers: map[string][]error{"n3": {refused}}}, "n3", "n3", "to n2: it did not answer a new connection, so it was not asked: no answer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			successor, err := r.handOverTo([]hraft.Server{voter("n2"), voter("n3")}, tc.script.steps())
			if successor != "" {
				t.Errorf("successor = %q, want none: no other node exists", successor)
			}
			if tc.wantErr == "" && err != nil {
				t.Errorf("err = %v, want none", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("err = %v, want one that holds %q", err, tc.wantErr)
			}
			if asked := strings.Join(tc.script.asked, " "); asked != tc.wantAsked {
				t.Errorf("transfers were asked of %q, want %q", asked, tc.wantAsked)
			}
			if released := strings.Join(tc.script.released, " "); released != tc.wantReleased {
				t.Errorf("released %q, want %q", released, tc.wantReleased)
			}
		})
	}
}

// silentPeer accepts connections and never reads or answers on them.
func silentPeer(t *testing.T) (address hraft.ServerAddress, accepted <-chan net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	conns := make(chan net.Conn, 4)
	go func() { // exits when the listener closes
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			conns <- conn
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		for {
			select {
			case conn := <-conns:
				_ = conn.Close()
			default:
				return
			}
		}
	})
	return hraft.ServerAddress(listener.Addr().String()), conns
}

// TestDroppingAPeersDialedConnectionsEndsAReadOnThem: a call of the library that waits on a peer
// which stopped answering is a read on a connection this node dialled; dropDialed fails it at
// once and leaves the connections to other peers alone.
func TestDroppingAPeersDialedConnectionsEndsAReadOnThem(t *testing.T) {
	layer, _ := streamUnderTest(t)
	frozen, _ := silentPeer(t)
	other, _ := silentPeer(t)
	toFrozen, err := layer.Dial(frozen, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	toOther, err := layer.Dial(other, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = toOther.Close() }()
	readEnded := make(chan error, 1)
	go func() {
		_, err := toFrozen.Read(make([]byte, 1))
		readEnded <- err
	}()
	layer.dropDialed(frozen)
	select {
	case err := <-readEnded:
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("the read on the dropped connection ended with %v, want net.ErrClosed", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a read on a connection to the dropped peer was still waiting 3s later")
	}
	if err := toOther.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var timedOut net.Error
	if _, err := toOther.Read(make([]byte, 1)); !errors.As(err, &timedOut) || !timedOut.Timeout() {
		t.Errorf("the connection to the other peer ended with %v, want it open (a read deadline)", err)
	}
}

// TestDroppingAPeerGivesUpADialToItInFlight: the library's call may still be dialling the peer
// that stopped answering, so dropDialed ends that dial too, and no dial to another peer.
func TestDroppingAPeerGivesUpADialToItInFlight(t *testing.T) {
	layer, _ := streamUnderTest(t)
	release := make(chan struct{})
	layer.dial = func(string, time.Duration) (net.Conn, error) {
		<-release
		return nil, errors.New("released by the test")
	}
	dialEnded := map[hraft.ServerAddress]chan error{"frozen:1": make(chan error, 1), "other:1": make(chan error, 1)}
	for address, ended := range dialEnded {
		go func() {
			_, err := layer.Dial(address, time.Minute)
			ended <- err
		}()
	}
	// Both dials must be registered before the drop, or it has nothing to give up.
	for deadline := time.Now().Add(3 * time.Second); ; {
		layer.mu.Lock()
		inFlight := len(layer.dialing)
		layer.mu.Unlock()
		if inFlight == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d dials in flight after 3s, want 2", inFlight)
		}
		time.Sleep(time.Millisecond)
	}
	layer.dropDialed("frozen:1")
	select {
	case err := <-dialEnded["frozen:1"]:
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("the dial to the dropped peer ended with %v, want net.ErrClosed", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a dial to the dropped peer was still waiting 3s later")
	}
	select {
	case err := <-dialEnded["other:1"]:
		t.Errorf("the dial to the other peer ended with %v, want it still in flight", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-dialEnded["other:1"]; err == nil || errors.Is(err, net.ErrClosed) {
		t.Errorf("the dial to the other peer ended with %v, want the dialer's own error", err)
	}
}

// TestEndingOutboundGivesUpDialsAndClosesDialedConnections: the library's shutdown waits for
// every call it has out, so a stop ends them first: a dial in flight, a read on a connection this
// node dialled, and any dial after it. A connection this node accepted is left to the library.
func TestEndingOutboundGivesUpDialsAndClosesDialedConnections(t *testing.T) {
	layer, address := streamUnderTest(t)
	frozen, _ := silentPeer(t)
	toFrozen, err := layer.Dial(frozen, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	dialWithHandshake(t, address, transport.Handshake{Channel: transport.HandshakeChannelRaft, ClusterID: [16]byte{9}, NodeID: "n2", Incarnation: 2})
	acceptedConn := make(chan net.Conn, 1)
	go func() { // exits when the layer closes, at the latest
		conn, err := layer.Accept()
		if err == nil {
			acceptedConn <- conn
		}
	}()
	var accepted net.Conn
	select {
	case accepted = <-acceptedConn:
	case <-time.After(3 * time.Second):
		t.Fatal("the inbound connection was not handed over within 3s")
	}
	// The library closes what it was handed; the layer's Close waits for that.
	defer func() { _ = accepted.Close() }()

	release := make(chan struct{})
	defer close(release)
	layer.dial = func(string, time.Duration) (net.Conn, error) {
		<-release
		return nil, errors.New("released by the test")
	}
	ended := make(chan error, 2)
	go func() {
		_, err := layer.Dial("frozen:1", time.Minute)
		ended <- err
	}()
	go func() {
		_, err := toFrozen.Read(make([]byte, 1))
		ended <- err
	}()
	for deadline := time.Now().Add(3 * time.Second); ; {
		layer.mu.Lock()
		inFlight := len(layer.dialing)
		layer.mu.Unlock()
		if inFlight == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the dial was not in flight after 3s")
		}
		time.Sleep(time.Millisecond)
	}
	layer.endOutbound()
	for range 2 {
		select {
		case err := <-ended:
			if !errors.Is(err, net.ErrClosed) {
				t.Errorf("an outbound call ended with %v, want net.ErrClosed", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("an outbound call was still waiting 3s after the node began to stop")
		}
	}
	if _, err := layer.Dial("frozen:1", time.Minute); !errors.Is(err, net.ErrClosed) {
		t.Errorf("a dial after the node began to stop ended with %v, want net.ErrClosed", err)
	}
	layer.mu.Lock()
	stillInbound := layer.inbound
	layer.mu.Unlock()
	if stillInbound != 1 {
		t.Errorf("%d accepted connections are open after the node began to stop, want the 1 it had: those are the library's to close", stillInbound)
	}
}
