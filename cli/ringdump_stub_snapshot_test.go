package cli

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
)

// stubSnapshotID is the session id a dumpStub with a snapshot answers.
var stubSnapshotID = [16]byte{0x9f, 0x2c, 0x51, 0xe0}

// dumpStubLog is a list of calls several goroutines add to.
type dumpStubLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *dumpStubLog) add(call string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, call)
}

func (l *dumpStubLog) copy() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// stubSnapshotIdle is the idle time of the snapshot a stub serves when its test scripted none: long
// enough that no keepalive falls inside a test.
const stubSnapshotIdle = time.Hour

// OpenSnapshot opens the scripted snapshot; a stub without one serves a snapshot that never fails.
func (s *dumpStub) OpenSnapshot(_ context.Context, databases []string) (dumpSnapshot, error) {
	s.mu.Lock()
	if s.snapshot == nil {
		s.snapshot = &dumpStubSnapshot{idle: stubSnapshotIdle}
	}
	s.mu.Unlock()
	if s.snapshot.openErr != nil {
		return dumpSnapshot{}, s.snapshot.openErr
	}
	scope := "every database"
	if databases != nil {
		scope = strings.Join(databases, ",")
	}
	s.snapshot.calls.add("open " + scope)
	s.snapshot.opened.Store(true)
	return dumpSnapshot{ID: stubSnapshotID, Idle: s.snapshot.idle}, nil
}

// KeepSnapshot answers a keepalive.
func (s *dumpStub) KeepSnapshot(_ context.Context, id [16]byte) error {
	if id != stubSnapshotID {
		return errors.New("the keepalive names another snapshot")
	}
	if s.snapshot.onKeep == nil {
		return nil
	}
	return s.snapshot.onKeep()
}

// CloseSnapshot ends the snapshot. A cancelled context fails it, as it would on a connection.
func (s *dumpStub) CloseSnapshot(ctx context.Context, id [16]byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id != stubSnapshotID {
		return errors.New("the close names another snapshot")
	}
	s.snapshot.calls.add("close")
	return nil
}

// Through is the stub read through its snapshot.
func (s *dumpStub) Through([16]byte) ringDumpSource { return dumpPinnedStub{s} }

// noteUnpinned counts a read that goes past an open snapshot.
func (s *dumpStub) noteUnpinned() {
	if s.snapshot != nil && s.snapshot.opened.Load() {
		s.snapshot.unpinned.Add(1)
	}
}

// dumpPinnedStub is a dumpStub's reads through its snapshot: logged, and refused as scripted.
type dumpPinnedStub struct{ *dumpStub }

func (s dumpPinnedStub) ListDocuments(ctx context.Context, database, bucket string, page ring.PageRequest) (ring.EntryPage, error) {
	s.snapshot.calls.add("list " + database + "/" + bucket)
	if err := s.snapshot.failures["ListDocuments "+database+"/"+bucket]; err != nil {
		return ring.EntryPage{}, err
	}
	return s.listDocuments(ctx, database, bucket, page)
}

func (s dumpPinnedStub) StoreList(ctx context.Context, database, bucket, id, field string, limit int, after []byte) (ring.ElementPage, error) {
	key := database + "/" + bucket + "/" + id + "/" + field
	s.snapshot.calls.add("store list " + key)
	if err := s.snapshot.failures["StoreList "+key]; err != nil {
		return ring.ElementPage{}, err
	}
	return s.storeList(ctx, database, bucket, id, field, limit, after)
}

func (s dumpPinnedStub) GetDocument(ctx context.Context, database, bucket, id string) (bson.Raw, error) {
	key := database + "/" + bucket + "/" + id
	s.snapshot.calls.add("get " + key)
	if err := s.snapshot.failures["GetDocument "+key]; err != nil {
		return nil, err
	}
	return s.getDocument(ctx, database, bucket, id)
}
