package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-server/transport"
)

// ErrLegacyOpcodeOnRingNode is the answer to a data opcode of the earlier single-engine
// protocol. A ring node holds its data in the ring; answering these from the legacy catalog
// made a legacy client see an empty database after a good login (BUG-0950).
var ErrLegacyOpcodeOnRingNode = errors.New("this node runs in ring mode and does not serve the earlier single-engine opcodes. " +
	"Nothing was read or written. Use the ring client (go get github.com/hoarddb/hoarddb-go/ring, package ring) " +
	"or the hoarddb command line, which speak the ring opcodes this node serves")

// legacyDataOpcodes are the opcodes the legacy handler answers from the legacy catalog. The
// handshake (AUTH, PING), health, node and user listings are not data and stay served.
var legacyDataOpcodes = map[transport.Opcode]bool{
	transport.OpPut: true, transport.OpGet: true, transport.OpDelete: true, transport.OpExists: true, transport.OpUpsert: true,
	transport.OpBatchPut: true, transport.OpBatch: true, transport.OpBatchUpsert: true,
	transport.OpFIFOPush: true, transport.OpFIFOPop: true, transport.OpFIFOPeek: true,
	transport.OpQueueClaim: true, transport.OpQueueAck: true, transport.OpQueueRelease: true, transport.OpQueueExtend: true,
	transport.OpDeadList: true, transport.OpDeadRequeue: true, transport.OpDeadDiscard: true, transport.OpDeadRestore: true,
	transport.OpLIFOPush: true, transport.OpLIFOPop: true, transport.OpLIFOPeek: true,
	transport.OpBTreeInsert: true, transport.OpBTreeLookup: true, transport.OpBTreeRange: true,
	transport.OpBTreeFirst: true, transport.OpBTreeLast: true,
	transport.OpHeapPush: true, transport.OpHeapPop: true,
	transport.OpBlobWrite: true, transport.OpBlobRead: true,
	transport.OpCreateDB: true, transport.OpCreateBucket: true, transport.OpDeleteDB: true, transport.OpDeleteBucket: true,
	transport.OpListBuckets: true, transport.OpListDBs: true, transport.OpBucketStats: true,
	transport.OpCount: true, transport.OpUpdate: true, transport.OpSearch: true, transport.OpScan: true, transport.OpDistinct: true,
	transport.OpAlterBucket: true, transport.OpConsistentGet: true, transport.OpGetFast: true,
	transport.OpDumpStart: true, transport.OpDumpChunk: true, transport.OpDumpDone: true,
	transport.OpRestoreStart: true, transport.OpRestoreChunk: true, transport.OpRestoreDone: true,
	transport.OpFieldPush: true, transport.OpFieldPop: true, transport.OpFieldPeek: true, transport.OpFieldPut: true,
	transport.OpFieldGet: true, transport.OpFieldDelete: true, transport.OpFieldLen: true, transport.OpFieldList: true,
	transport.OpDeclareStoreFields: true, transport.OpBucketInfo: true,
}

// nonDataOpcodes are the opcodes that are neither ring opcodes nor legacy data: the handshake
// and its replies, response frames, heartbeats and observability, user and auth-config
// management, the unimplemented bulk stream, and the earlier cluster mode's opcodes (which
// NewHandler refuses with ErrOldClusterOpcode). TestEveryOpcodeIsClassifiedForLegacyRefusal reads
// this list, so a new opcode is placed here or refused as legacy data.
var nonDataOpcodes = map[transport.Opcode]bool{
	transport.OpAuth: true, transport.OpAuthOK: true, transport.OpAuthFail: true,
	transport.OpAuthChallenge: true, transport.OpAuthProof: true,
	transport.OpGetResponse: true, transport.OpExistsResponse: true, transport.OpUpsertOK: true,
	transport.OpBatchPutOK: true, transport.OpBatchOK: true, transport.OpBatchUpsertOK: true,
	transport.OpFIFOPopResponse: true, transport.OpLIFOPopResponse: true, transport.OpBTreeResponse: true,
	transport.OpHeapPopResponse: true, transport.OpBlobReadResponse: true, transport.OpGetFastResponse: true,
	transport.OpPing: true, transport.OpPong: true, transport.OpError: true,
	transport.OpHealthCheck: true, transport.OpListNodes: true,
	transport.OpUserCreate: true, transport.OpUserAlter: true, transport.OpUserDrop: true,
	transport.OpUserList: true, transport.OpUserGet: true, transport.OpUserGrant: true, transport.OpUserRevoke: true,
	transport.OpAuthConfigPush: true, transport.OpAuthConfigAck: true,
	transport.OpStreamOpen: true, transport.OpStreamData: true, transport.OpStreamEnd: true, transport.OpStreamAck: true,
	transport.OpGossip: true, transport.OpReplPush: true, transport.OpReplAck: true,
	transport.OpMigrateStart: true, transport.OpMigrateData: true, transport.OpMigrateDone: true,
	transport.OpClusterPropose: true, transport.OpClusterAdd: true, transport.OpMigrate: true,
	transport.OpClusterRemove: true, transport.OpClusterProbe: true, transport.OpClusterProbeReply: true,
	transport.OpVersionedGet: true, transport.OpMembershipChange: true,
}

// ErrOldClusterOpcode is the answer to the eleven opcodes of the earlier cluster mode: the
// eight its members sent one another and the three its operator sent. This build has no such
// mode, so every node answers each of them with this one refusal, whatever the frame carries.
var ErrOldClusterOpcode = errors.New("this opcode belongs to the earlier cluster mode, which this build does not have. " +
	"Nothing was read or changed. A node of this build is a ring node: run 'join <node>@<host:port>' on a cluster member to add a node, " +
	"'remove-node <node>' to remove one that is down or dead, and 'status' to see the cluster")

// oldClusterOpcodes are the opcodes NewHandler answers with ErrOldClusterOpcode.
var oldClusterOpcodes = map[transport.Opcode]bool{
	transport.OpGossip: true, transport.OpReplPush: true, transport.OpClusterPropose: true, transport.OpMembershipChange: true,
	transport.OpMigrateStart: true, transport.OpMigrateData: true, transport.OpMigrateDone: true, transport.OpVersionedGet: true,
	transport.OpClusterAdd: true, transport.OpClusterRemove: true, transport.OpMigrate: true,
}

// refuseLegacyData answers a legacy data opcode with ErrLegacyOpcodeOnRingNode and hands every
// other frame to next. It sits behind the ring handler, so a ring opcode never reaches it.
func refuseLegacyData(next transport.RequestHandler) transport.RequestHandler {
	return func(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
		if legacyDataOpcodes[frame.Opcode] {
			refusal := fmt.Errorf("opcode %s: %w", frame.Opcode, ErrLegacyOpcodeOnRingNode)
			return refusedBeforeApply(frame.Opcode, errorFrame(frame, refusal), nil), nil
		}
		return next(ctx, frame)
	}
}
