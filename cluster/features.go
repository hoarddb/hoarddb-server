package cluster

import "fmt"

// Feature is one item of the replicated vocabulary a build may write only when the cluster runs a
// version that carries it: a statement clause, a command kind, a field of a command, a value a
// command accepts, or a snapshot path. Name is the noun phrase the refusal opens with; Level is the
// cluster version that carries the item.
type Feature struct {
	Name  string
	Level uint8
}

// The items buffered durability (buffered-durability spec 2) adds at the level that carries it. The
// names open the refusal RequireFeature writes, so each is a noun phrase a developer can read.
var (
	// FeatureBufferedDurability is a create database that names durability: buffered.
	FeatureBufferedDurability = Feature{Name: "durability: buffered", Level: 8}
	// FeatureAlterDurability is an alter database that names durability.
	FeatureAlterDurability = Feature{Name: "alter database durability", Level: 8}
	// FeatureSyncDatabase is the sync_database command, which D2 adds; its name and level are fixed
	// here so the vocabulary golden and the texts carry them once.
	FeatureSyncDatabase = Feature{Name: "sync_database", Level: 8}
	// FeatureForwardedRewrite is FORWARD_REWRITE: a member that does not own a bucket's declaration
	// sends a drop's or an alter's step to the member that does. Below its level the member sends
	// nothing new and refuses as before, so no build that predates the kind receives it.
	FeatureForwardedRewrite = Feature{Name: "drop bucket and alter bucket through a member that does not own the declaration", Level: 8}
	// FeatureCatchUpKind is the kind byte of CATCHUP_REQ: a member sends the 25-byte form only once
	// this level is committed, so a build that decodes only the 24-byte form never sees it.
	FeatureCatchUpKind = Feature{Name: "the catch-up kind of CATCHUP_REQ", Level: 8}
)

// FeatureDumpSnapshot is the dump snapshot: the dump_open, dump_keepalive and dump_close commands, the
// DUMP_PIN and DUMP_PIN_REPLY kinds, the snapshot member of the read options and of SLOT_LIST, the
// snapshot flag of FORWARD_READ, and the SNAPSHOT_ENDED code (0x2D). Nothing of it is replicated or
// written to disk, so it moves no state level and no ring format; it is gated because every piece is
// a shared surface a build of the release before cannot read (rolling-upgrades contract R4).
var FeatureDumpSnapshot = Feature{Name: "the dump snapshot (dump_open)", Level: 8}

// FeatureStoppingRefusal is the STOPPING code (0x2C) a draining node answers a write with. It is a
// code of the client protocol and of the forward reply, both shared surfaces (rolling-upgrades
// contract R4): the release before level 8 has not registered it, and its ring encoder and its
// driver-facing check downgrade or refuse a code they do not know. Below the level a draining node
// refuses with UNAVAILABLE instead; the drain is the same.
var FeatureStoppingRefusal = Feature{Name: "the STOPPING refusal", Level: 8}

// FeatureReadyPositions is HANDOFF_READY's new form, a position per pair instead of the least over
// the pairs it names (BUG-1057 part 2). It is a shared surface a build of the release before cannot
// decode (rolling-upgrades contract R4); below the level the old form is sent. Nothing of it is
// stored, so it moves no state level and no ring format.
var FeatureReadyPositions = Feature{Name: "a position per pair in HANDOFF_READY", Level: 8}

// FeatureLogCut is the one-shot log cut (ring/CUT_LOG_ONCE). It writes nothing replicated; it is gated because
// a build before the boot clamp cannot open a directory whose log was cut (rolling-upgrades contract R9), so no
// cut may happen while a member could still be rolled back to such a build.
var FeatureLogCut = Feature{Name: "the log cut (CUT_LOG_ONCE)", Level: 8}

// RequireFeature returns nil when the cluster version have carries f, and the refusal that names the
// item and the version to finalize to when it does not (cluster-version spec 7.5's baseline
// sentence, release-2 form). A zero Feature is carried by every version: it is how a caller with no feature asks.
// The sentence quotes the two statements an operator runs.
func RequireFeature(have uint8, f Feature) error {
	if f.Level <= have {
		return nil
	}
	return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf(
		"%s needs cluster version %d, and this cluster runs version %d, so it is off. Every member must run a build that supports version %d ('status upgrade' shows which do); then run 'finalize to %d'.",
		f.Name, f.Level, have, f.Level, f.Level)}
}
