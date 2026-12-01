package main

import (
	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// ringAlterDatabaseReplyFields are the members of an alter_database reply. The request members
// cmd, database and rf are in ringFieldTable["admin"].
var ringAlterDatabaseReplyFields = []string{"cmd", "database_id", "rf", "was_rf", "copies_ready", "copies_total"}

// alterDatabaseVectors are alter_database: a raise and its reply, and the refusals a driver must tell
// apart. It is added last so no earlier vector's request id moves.
func (b *ringBuilder) alterDatabaseVectors() {
	fields := ringFieldTable["admin"]
	rf := int32(2)
	raise := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminAlterDatabase, Database: "app", RF: &rf}))
	b.exchange("ring admin: raise a database's replication factor", "alter_database takes database and rf, both required, and only raises: it answers at once and the copies are made in the background. The reply is the committed row after the raise: database_id, rf, was_rf, and copies_ready of copies_total slot copies holding their committed seed bit. A raise to the factor in force changes nothing and answers was_rf equal to rf. Needs the cluster-manager role.",
		transport.OpRingAdmin, fields, raise, ringAlterDatabaseReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminAlterDatabase,
			DatabaseID: 1, RF: 2, WasRF: 1, CopiesReady: 8192, CopiesTotal: 16384})))
	b.refused("ring admin: raise above what the cluster holds", "RF_UNSUPPORTED (0x17, exit 2): a factor above 1 needs 3 voters, and a factor needs that many active data members. Nothing was changed.",
		transport.OpRingAdmin, fields, raise, wire.RingError{Code: hc.CodeRFUnsupported, Message: hc.CodeRFUnsupported.Text(hc.CondRFUnsupportedAlterVoters, map[string]string{"rf": "2", "n": "2", "v": "2", "db": "app"})}, "3 voters", "Nothing was changed")
	b.refused("ring admin: raise while a member is not active", "UNAVAILABLE (0x06, exit 8): a raise is refused while any member is down, joining or leaving, and while the copies of the factor in force are still being made. Nothing was changed; raise again when every member is active.",
		transport.OpRingAdmin, fields, raise, wire.RingError{Code: hc.CodeUnavailable, Message: hc.CodeUnavailable.Text(hc.CondAlterMemberNotActive, map[string]string{"db": "app", "node": "node-b", "state": "down"})}, "node-b is down", "raise again once every member is active")
	lower := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminAlterDatabase, Database: "app", RF: ptrInt32(1)}))
	b.refused("ring admin: lowering a database's replication factor", "INVALID_ARGUMENT (0x04, exit 2): this build only raises the factor. Nothing was changed.",
		transport.OpRingAdmin, fields, lower, wire.RingError{Code: hc.CodeInvalidArgument, Message: hc.CodeInvalidArgument.Text(hc.CondAlterLowering, map[string]string{"db": "app", "rf": "3"})}, "lowering it is not available yet")
	b.refused("ring admin: alter_database without the cluster-manager role", "alter_database needs the cluster-manager role granted on every database; PERMISSION_DENIED names no database.",
		transport.OpRingAdmin, fields, raise, wire.RingError{Code: hc.CodePermissionDenied, Message: "this session cannot run that command: raising a database's replication factor is run by the cluster-manager role granted on every database (cluster-manager@*). Nothing was done. Ask an administrator to run 'grant role cluster-manager@* to <user>' if the user should run it"}, "cluster-manager")
	b.refusal("ring admin refused: alter_database without rf", "rf is required.", transport.OpRingAdmin, "request", fields, ringDoc("cmd", wire.AdminAlterDatabase, "database", "app"))
	b.refusal("ring admin refused: alter_database rf as int64", "rf is an int32.", transport.OpRingAdmin, "request", fields, ringDoc("cmd", wire.AdminAlterDatabase, "database", "app", "rf", int64(2)))
}
