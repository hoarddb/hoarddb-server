package wire

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestLogSyncRoundTrips: LOG_SYNC_REPLY is [status:1] then the synced sequence for OK or
// [len:2][message] for REFUSED, and a body of any other shape is refused whole. Against: a
// decoder that reads a refusal as a sequence, an empty message, trailing bytes.
func TestLogSyncRoundTrips(t *testing.T) {
	ok, err := EncodeLogSyncReply(LogSyncReply{SyncedSeq: 1 << 40})
	if err != nil || len(ok) != 9 || ok[0] != 0 {
		t.Fatalf("OK body %x, %v", ok, err)
	}
	if got, err := DecodeLogSyncReply(ok); err != nil || got != (LogSyncReply{SyncedSeq: 1 << 40}) {
		t.Fatalf("OK round trip %+v, %v", got, err)
	}
	refused, err := EncodeLogSyncReply(LogSyncReply{Refused: "n2 is behind"})
	if err != nil || refused[0] != 1 || len(refused) != 1+2+len("n2 is behind") {
		t.Fatalf("REFUSED body %x, %v", refused, err)
	}
	if got, err := DecodeLogSyncReply(refused); err != nil || got.Refused != "n2 is behind" {
		t.Fatalf("REFUSED round trip %+v, %v", got, err)
	}
	if _, err := EncodeLogSyncReply(LogSyncReply{Refused: strings.Repeat("x", 16385)}); err == nil {
		t.Error("a message of 16,385 bytes was encoded")
	}
	for name, body := range map[string][]byte{
		"empty":            {},
		"unknown status":   {2, 0, 0, 0, 0, 0, 0, 0, 0},
		"short OK":         ok[:8],
		"long OK":          append(append([]byte{}, ok...), 0),
		"empty refusal":    {1, 0, 0},
		"short refusal":    refused[:len(refused)-1],
		"trailing refusal": append(append([]byte{}, refused...), 'x'),
	} {
		if _, err := DecodeLogSyncReply(body); err == nil {
			t.Errorf("%s body %x was accepted", name, body)
		}
	}
}

// fakeLogSync is the peers of a fan-out: each member answers as its entry of answers says.
type fakeLogSync struct {
	mu      sync.Mutex
	answers map[string]func(ctx context.Context) (LogSyncReply, error)
	asked   []string
}

func (f *fakeLogSync) LogSync(ctx context.Context, member string, _ uint64) (LogSyncReply, error) {
	f.mu.Lock()
	f.asked = append(f.asked, member)
	answer := f.answers[member]
	f.mu.Unlock()
	return answer(ctx)
}

func answerOK(context.Context) (LogSyncReply, error) { return LogSyncReply{SyncedSeq: 9}, nil }

func logSyncPlanOf(peers logSyncCaller, local func(context.Context) error) logSyncPlan {
	return logSyncPlan{Database: "load", DatabaseID: 7, Self: "n1", Members: []string{"n3", "n1", "n2"}, Local: local, Peers: peers}
}

func noLocalWork(context.Context) error { return nil }

// TestSyncDatabaseWaitsForEveryMembersFsync: the fan-out returns only when every member has confirmed,
// however long a peer takes; a peer that refuses (a failed fsync) is the failed-fsync refusal; a peer
// silent past logSyncTimeout is the no-answer refusal, naming it. Against: a fan-out that returns on
// the first answer or on a quorum, one that counts a refusal as a confirmation, and one with no bound.
func TestSyncDatabaseWaitsForEveryMembersFsync(t *testing.T) {
	t.Run("a blocked peer holds the answer until it is released", func(t *testing.T) {
		release := make(chan struct{})
		peers := &fakeLogSync{answers: map[string]func(context.Context) (LogSyncReply, error){
			"n2": answerOK,
			"n3": func(ctx context.Context) (LogSyncReply, error) {
				select {
				case <-release:
					return LogSyncReply{SyncedSeq: 9}, nil
				case <-ctx.Done():
					return LogSyncReply{}, ctx.Err()
				}
			},
		}}
		type outcome struct {
			synced int
			err    error
		}
		done := make(chan outcome, 1)
		go func() {
			synced, err := runLogSync(context.Background(), logSyncPlanOf(peers, noLocalWork))
			done <- outcome{synced, err}
		}()
		select {
		case got := <-done:
			t.Fatalf("returned %+v while n3 had not confirmed", got)
		case <-time.After(150 * time.Millisecond):
		}
		close(release)
		got := <-done
		if got.err != nil || got.synced != 3 {
			t.Fatalf("after the release: synced %d, err %v, want 3 and nil", got.synced, got.err)
		}
	})
	t.Run("a refusal is R11 and names the node", func(t *testing.T) {
		peers := &fakeLogSync{answers: map[string]func(context.Context) (LogSyncReply, error){
			"n2": func(context.Context) (LogSyncReply, error) {
				return LogSyncReply{Refused: cluster.LogFailedText("n2", "disk gone", 41)}, nil
			},
			"n3": answerOK,
		}}
		_, err := runLogSync(context.Background(), logSyncPlanOf(peers, noLocalWork))
		message := unavailableMessage(t, err)
		for _, want := range []string{"sync_database load: the log of n2 failed an fsync (disk gone)", "after log sequence 41 may be lost", "Restart n2, then reload what was written to load"} {
			if !strings.Contains(message, want) {
				t.Errorf("R11 %q does not contain %q", message, want)
			}
		}
	})
	t.Run("a member behind the sender is R10 with the reason", func(t *testing.T) {
		peers := &fakeLogSync{answers: map[string]func(context.Context) (LogSyncReply, error){
			"n2": func(context.Context) (LogSyncReply, error) {
				return LogSyncReply{Refused: "n2 has applied state_seq 3"}, nil
			},
			"n3": answerOK,
		}}
		_, err := runLogSync(context.Background(), logSyncPlanOf(peers, noLocalWork))
		message := unavailableMessage(t, err)
		if !strings.Contains(message, "n2 did not confirm") || !strings.Contains(message, "n2 has applied state_seq 3") {
			t.Errorf("R10 %q does not name n2 and its reason", message)
		}
	})
	t.Run("a silent peer is R10 after the bound", func(t *testing.T) {
		old := logSyncTimeout
		logSyncTimeout = 80 * time.Millisecond
		t.Cleanup(func() { logSyncTimeout = old })
		peers := &fakeLogSync{answers: map[string]func(context.Context) (LogSyncReply, error){
			"n2": answerOK,
			"n3": func(ctx context.Context) (LogSyncReply, error) { <-ctx.Done(); return LogSyncReply{}, ctx.Err() },
		}}
		started := time.Now()
		_, err := runLogSync(context.Background(), logSyncPlanOf(peers, noLocalWork))
		if time.Since(started) > 5*time.Second {
			t.Fatalf("the fan-out took %v with a 80 ms bound", time.Since(started))
		}
		message := unavailableMessage(t, err)
		for _, want := range []string{"sync_database load: n3 did not confirm that its log is on disk", "alter database load { durability: durable }", "Run 'nodes'"} {
			if !strings.Contains(message, want) {
				t.Errorf("R10 %q does not contain %q", message, want)
			}
		}
	})
	t.Run("this node's own leg runs without the wire and a failure of it is R11", func(t *testing.T) {
		peers := &fakeLogSync{answers: map[string]func(context.Context) (LogSyncReply, error){"n2": answerOK, "n3": answerOK}}
		synced, err := runLogSync(context.Background(), logSyncPlanOf(peers, noLocalWork))
		if err != nil || synced != 3 {
			t.Fatalf("synced %d, err %v", synced, err)
		}
		if slicesContain(peers.asked, "n1") {
			t.Errorf("this node asked itself over the wire: %v", peers.asked)
		}
		_, err = runLogSync(context.Background(), logSyncPlanOf(peers, func(context.Context) error {
			return &logFailure{cause: "disk gone", after: 12}
		}))
		if message := unavailableMessage(t, err); !strings.Contains(message, "the log of n1 failed an fsync (disk gone)") {
			t.Errorf("R11 for this node: %q", message)
		}
	})
}

func slicesContain(items []string, want string) bool {
	for _, item := range items {
		if item == want {
			return true
		}
	}
	return false
}

func unavailableMessage(t *testing.T, err error) string {
	t.Helper()
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeUnavailable {
		t.Fatalf("got %v, want an UNAVAILABLE refusal", err)
	}
	return coded.Message
}

// TestLogSyncWaitsForTheSendersStateSeq: a member that has not applied the state_seq the sender had
// applied refuses with the reason, and one that has answers OK with its synced sequence. Against: a
// serve that syncs at once and so confirms a log for a database its state does not know yet.
func TestLogSyncWaitsForTheSendersStateSeq(t *testing.T) {
	node := catchUpNode(t)
	env := transport.Envelope{Kind: transport.KindLogSync, DBID: 1, StateSeq: uint64(node.raft.StateSeq()) + 5}
	reply, err := node.serveLogSync(context.Background(), env, nil)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Env.Kind != transport.KindLogSyncReply {
		t.Fatalf("answered kind 0x%02x", reply.Env.Kind)
	}
	got, err := DecodeLogSyncReply(reply.Body)
	if err != nil || got.Refused == "" || !strings.Contains(got.Refused, "state_seq") {
		t.Fatalf("a member behind its sender answered %+v, %v, want a refusal that names state_seq", got, err)
	}
	env.StateSeq = uint64(node.raft.StateSeq())
	reply, err = node.serveLogSync(context.Background(), env, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err = DecodeLogSyncReply(reply.Body); err != nil || got.Refused != "" || got.SyncedSeq < node.wal.LastSequence() {
		t.Fatalf("a member level with its sender answered %+v, %v, want OK through %d", got, err, node.wal.LastSequence())
	}
	if _, err := node.serveLogSync(context.Background(), env, []byte{1}); err == nil {
		t.Error("a LOG_SYNC with a body was served")
	}
}
