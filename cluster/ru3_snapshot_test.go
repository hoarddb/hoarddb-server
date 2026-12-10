package cluster

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"testing"

	vendorbsoncore "go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
)

// RU-3 acceptance tests for the snapshot of the cluster version (cluster-version spec 4.6, edit E2 of
// the review): the encoder writes only the fields its version carries, the decoder refuses a field
// above it and requires one at or below it, and both rules cover nested paths and not only the
// top-level names. Each row names one item of a different family with a level above the state's,
// because one flat rule over the top level would pass every test but the four families. No test in
// this package runs in parallel: the table is a package variable a test swaps, so a later
// t.Parallel() in package cluster would make it flaky.

// ru3SnapshotField is one item of the rule with the two states the tests need: zero, the Go zero
// value the encoder must omit at a version below the item, and set, a value it must refuse there.
type ru3SnapshotField struct {
	item vocabularyItem
	zero func(*ClusterState)
	set  func(*ClusterState)
	// key is the BSON key of the field, for the assertion that the bytes do not carry it and that a
	// refusal is about it.
	key string
	// container is where the key sits: "" is the top-level document, "settings" its embedded
	// document, and any other name is an array whose first row holds the key. It is what makes the
	// missing-element test reach each reader on its own.
	container string
}

// ru3SnapshotFields is one item of every family the rule covers: the top level, settings, members,
// databases and seed bitmaps.
func ru3SnapshotFields() []ru3SnapshotField {
	return []ru3SnapshotField{
		{
			item: vocabularyItem{Path: "snapshot.next_database_id"},
			zero: func(st *ClusterState) { st.NextDatabaseID = 0 },
			set:  func(st *ClusterState) { st.NextDatabaseID = 5 },
			key:  "next_database_id",
		},
		{
			item:      vocabularyItem{Path: "snapshot.settings.stale_reads"},
			zero:      func(st *ClusterState) { st.Settings.StaleReads = false },
			set:       func(st *ClusterState) { st.Settings.StaleReads = true },
			key:       "stale_reads",
			container: "settings",
		},
		{
			item:      vocabularyItem{Path: "snapshot.members[].witness"},
			zero:      func(st *ClusterState) { st.Members[0].Witness = false },
			set:       func(st *ClusterState) { st.Members[0].Witness = true },
			key:       "witness",
			container: "members",
		},
		{
			item:      vocabularyItem{Path: "snapshot.databases[].storage"},
			zero:      func(st *ClusterState) { st.Databases[0].Storage = StorageDisk },
			set:       func(st *ClusterState) { st.Databases[0].Storage = StorageMemory },
			key:       "storage",
			container: "databases",
		},
		{
			item:      vocabularyItem{Path: "snapshot.seed_bitmaps[].db_id"},
			zero:      func(st *ClusterState) { st.SeedBitmaps[0].DBID = 0 },
			set:       func(st *ClusterState) { st.SeedBitmaps[0].DBID = 5 },
			key:       "db_id",
			container: "seed_bitmaps",
		},
	}
}

// ru3WithoutElement returns doc with the element key removed from field.container and every other
// element left in place, so a reader that requires the element reports it as missing rather than as
// a field out of order.
func ru3WithoutElement(t *testing.T, doc []byte, field ru3SnapshotField) []byte {
	t.Helper()
	if field.container == "" {
		return ru3DropElement(t, doc, field.key)
	}
	elems, err := vendorbsoncore.Document(doc).Elements()
	if err != nil {
		t.Fatalf("reading the elements of the state: %v", err)
	}
	var body []byte
	for _, elem := range elems {
		if elem.Key() != field.container {
			body = append(body, elem...)
			continue
		}
		if field.container == "settings" {
			row := ru3DropElement(t, []byte(elem.Value().Document()), field.key)
			body = append(body, vendorbsoncore.AppendDocumentElement(nil, field.container, row)...)
			continue
		}
		body = append(body, ru3DropFromFirstRow(t, elem.Value().Array(), field.container, field.key)...)
	}
	return vendorbsoncore.BuildDocument(nil, body)
}

// ru3DropFromFirstRow rebuilds the array arr without the element key of its first row.
func ru3DropFromFirstRow(t *testing.T, arr vendorbsoncore.Array, container, key string) []byte {
	t.Helper()
	rows, err := arr.Values()
	if err != nil || len(rows) == 0 {
		t.Fatalf("the state has no %s row to take %q from: %v", container, key, err)
	}
	var rebuilt [][]byte
	for i, row := range rows {
		doc := []byte(row.Document())
		if i == 0 {
			doc = ru3DropElement(t, doc, key)
		}
		rebuilt = append(rebuilt, vendorbsoncore.AppendDocumentElement(nil, strconv.Itoa(i), doc))
	}
	return vendorbsoncore.AppendArrayElement(nil, container, vendorbsoncore.BuildDocument(nil, bytes.Join(rebuilt, nil)))
}

// ru3DropElement returns doc without the element key, every other element in place.
func ru3DropElement(t *testing.T, doc []byte, key string) []byte {
	t.Helper()
	var found bool
	kept := stateRebuild(t, doc, func(elems []vendorbsoncore.Element) []vendorbsoncore.Element {
		out := make([]vendorbsoncore.Element, 0, len(elems))
		for _, elem := range elems {
			if elem.Key() == key {
				found = true
				continue
			}
			out = append(out, elem)
		}
		return out
	})
	if !found {
		t.Fatalf("the document has no element %q to drop", key)
	}
	return kept
}

// ru3SnapshotTable is the build's table with one snapshot item at the level that carries it.
func ru3SnapshotTable(item vocabularyItem, name string) vocabulary {
	return vocabulary{item: Feature{Name: name, Level: ru3Item}}
}

// ru3StateAt is the full state at a cluster version.
func ru3StateAt(version uint8) ClusterState {
	st := stateFull()
	st.ClusterVersion = version
	return st
}

// TestASnapshotFieldAboveTheClusterVersionIsNotWritten pins the writer's half: a field whose item the
// version does not carry is left out of the document when it holds its zero value, for every family,
// and the document round-trips through the decoder, which knows that absence is the only form such a
// field may take at that version. Against: the encoder writing every field it knows (the key is in
// the bytes), one that judges at the build's own level rather than the state's version (same
// omission, but the refusal below and the decoder test are then wrong), and one that writes the key
// with a zero value.
func TestASnapshotFieldAboveTheClusterVersionIsNotWritten(t *testing.T) {
	for _, field := range ru3SnapshotFields() {
		t.Run(field.item.Path, func(t *testing.T) {
			ru3Vocabulary(t, ru3SnapshotTable(field.item, "a field of the next release"))
			st := ru3StateAt(ru3Version)
			field.zero(&st)
			raw, err := EncodeClusterState(st)
			if err != nil {
				t.Fatalf("a state whose %s holds its zero value does not encode at version %d: %v", field.item.Path, ru3Version, err)
			}
			if bytes.Contains(raw, []byte(field.key)) {
				t.Errorf("the snapshot at version %d carries %q, which needs version %d", ru3Version, field.key, ru3Item)
			}
			back, err := DecodeClusterState(raw)
			if err != nil {
				t.Fatalf("the snapshot the encoder wrote does not decode at version %d: %v", ru3Version, err)
			}
			again, err := EncodeClusterState(back)
			if err != nil {
				t.Fatalf("the decoded state does not encode: %v", err)
			}
			if !bytes.Equal(raw, again) {
				t.Error("the state does not round-trip: the decoder did not read what the encoder wrote")
			}
		})
	}
}

// TestASnapshotFieldAboveTheClusterVersionWithAValueIsRefused pins the other half: a field above the
// version that holds a value is refused, not silently dropped, because dropping it would lose data
// the state holds. Against: an encoder that omits the field whatever it holds (the value is lost and
// this returns nil), which is the failure the spec calls out.
func TestASnapshotFieldAboveTheClusterVersionWithAValueIsRefused(t *testing.T) {
	for _, field := range ru3SnapshotFields() {
		t.Run(field.item.Path, func(t *testing.T) {
			name := "a field of the next release"
			ru3Vocabulary(t, ru3SnapshotTable(field.item, name))
			st := ru3StateAt(ru3Version)
			field.set(&st)
			raw, err := EncodeClusterState(st)
			if err == nil {
				t.Fatalf("a state at version %d wrote %s, which holds a value and needs version %d (%d bytes)", ru3Version, field.item.Path, ru3Item, len(raw))
			}
			if want := fmt.Sprintf("needs cluster version %d", ru3Item); !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal %q does not say %q", err, want)
			}
		})
	}
}

// TestADecoderRefusesASnapshotFieldItsVersionDoesNotCarry pins the reader's half: the version a
// snapshot is judged at is the one in its own bytes, so a document that carries an item above that
// version is refused, and the same document at the version that carries it is read. Against: a
// decoder that judges at the build's own level or at 255 instead of the snapshot's cluster_version
// (the bytes are accepted), which would let a member read vocabulary its state does not hold.
func TestADecoderRefusesASnapshotFieldItsVersionDoesNotCarry(t *testing.T) {
	for _, field := range ru3SnapshotFields() {
		t.Run(field.item.Path, func(t *testing.T) {
			name := "a field of the next release"
			ru3Vocabulary(t, ru3SnapshotTable(field.item, name))

			below := ru3StateAt(ru3Version)
			field.set(&below)
			if _, err := DecodeClusterState(encodeClusterStateInGivenOrder(below)); err == nil {
				t.Fatalf("a snapshot at version %d was read with %s, which needs version %d", ru3Version, field.item.Path, ru3Item)
			} else if !strings.Contains(err.Error(), name) {
				t.Errorf("the refusal %q does not name the item %q", err, name)
			}

			carried := ru3StateAt(ru3Item)
			field.set(&carried)
			if _, err := DecodeClusterState(encodeClusterStateInGivenOrder(carried)); err != nil {
				t.Fatalf("a snapshot at version %d does not read %s, the level that carries it: %v", ru3Item, field.item.Path, err)
			}
		})
	}
}

// TestADecoderRequiresASnapshotFieldItsVersionCarries pins the second half of the reader's rule
// (spec 4.6, note section 1): a field at or below the snapshot's own cluster_version is required, so
// a row with that element removed is refused as missing and the refusal names it; the very same
// removal one version below the row is the form the encoder writes there and reads. Against: a
// reader that defaults a carried field it does not find (a truncated or hand-built snapshot would
// then restore witness false, db_id 0 or storage disk instead of stopping), which the second leg
// alone cannot see because absence is legal below the row.
func TestADecoderRequiresASnapshotFieldItsVersionCarries(t *testing.T) {
	for _, field := range ru3SnapshotFields() {
		t.Run(field.item.Path, func(t *testing.T) {
			name := "a field of the next release"
			ru3Vocabulary(t, ru3SnapshotTable(field.item, name))

			carried := ru3StateAt(ru3Item)
			field.set(&carried)
			_, err := DecodeClusterState(ru3WithoutElement(t, encodeClusterStateInGivenOrder(carried), field))
			if err == nil {
				t.Fatalf("a snapshot at version %d was read without %s, which its version carries: a missing field is not a default", ru3Item, field.item.Path)
			}
			if !strings.Contains(err.Error(), field.key) {
				t.Errorf("the refusal %q does not name %q, the element that is missing", err, field.key)
			}

			below := ru3StateAt(ru3Version)
			field.zero(&below)
			if _, err := DecodeClusterState(ru3WithoutElement(t, encodeClusterStateInGivenOrder(below), field)); err != nil {
				t.Fatalf("a snapshot at version %d was refused without %s, the only form the encoder writes for it at that version: %v", ru3Version, field.item.Path, err)
			}
		})
	}
}

// TestASnapshotFieldTheClusterVersionCarriesIsWritten pins the threshold from the writer's side: at
// the level that carries the row the field is written even when it holds its Go zero value and the
// snapshot decodes again, and one version below the row the same zero-valued field is left out.
// Against: an encoder that decides the omission from the value rather than from the level (the
// omission registered before the level check), which passes the other snapshot tests and writes a
// snapshot at the carrying level that its own decoder there refuses.
func TestASnapshotFieldTheClusterVersionCarriesIsWritten(t *testing.T) {
	for _, field := range ru3SnapshotFields() {
		t.Run(field.item.Path, func(t *testing.T) {
			ru3Vocabulary(t, ru3SnapshotTable(field.item, "a field of the next release"))

			carried := ru3StateAt(ru3Item)
			field.zero(&carried)
			raw, err := EncodeClusterState(carried)
			if err != nil {
				t.Fatalf("a state at version %d, which carries %s, does not encode: %v", ru3Item, field.item.Path, err)
			}
			if !bytes.Contains(raw, []byte(field.key)) {
				t.Fatalf("the snapshot at version %d omits %q, which that version carries and its decoder requires", ru3Item, field.key)
			}
			back, err := DecodeClusterState(raw)
			if err != nil {
				t.Fatalf("the snapshot the encoder wrote at version %d does not decode: %v", ru3Item, err)
			}
			again, err := EncodeClusterState(back)
			if err != nil {
				t.Fatalf("the decoded state does not encode at version %d: %v", ru3Item, err)
			}
			if !bytes.Equal(raw, again) {
				t.Error("the state does not round-trip at the level that carries the field")
			}

			below := ru3StateAt(ru3Version)
			field.zero(&below)
			omitted, err := EncodeClusterState(below)
			if err != nil {
				t.Fatalf("a state at version %d does not encode: %v", ru3Version, err)
			}
			if bytes.Contains(omitted, []byte(field.key)) {
				t.Errorf("the snapshot at version %d carries %q, which needs version %d", ru3Version, field.key, ru3Item)
			}
		})
	}
}

// TestThisReleaseGatesNoVocabularyAboveItsOwnLevel is the guard on the production tables: a row
// belongs to a level the build can run below its own, and no row is above the build's level, where it
// would gate an item no command of this build writes. Against: a builder "testing" the gate by adding
// a row to the table the build ships.
func TestThisReleaseGatesNoVocabularyAboveItsOwnLevel(t *testing.T) {
	// A build that runs cluster versions below its own level gates the items between them: every row
	// is above the lowest version it runs (a row at or below it would never fire) and no row is above
	// the build's own level (nothing of this build writes it).
	// On purpose: the level-8 removal refusals (a removed row refusing a registration at or below its own
	// incarnation, the voter guard, the version gate of remove-node) are applier or statement refusals,
	// and the removal's ledger entry is a kind a build without it already refuses as a whole, so none of
	// them has a vocabulary row.
	for item, feature := range vocabularyLevels {
		if feature.Level <= MinStateLevel() || feature.Level > StateLevel {
			t.Errorf("the build's vocabulary table carries %+v at version %d: a row must be above the lowest version this build runs (%d) and at most its own level %d", item, feature.Level, MinStateLevel(), StateLevel)
		}
	}
}
