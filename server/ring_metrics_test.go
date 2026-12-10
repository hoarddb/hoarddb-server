package server

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// labelledSeries is one series of a gathered counter family: its label values and its value.
type labelledSeries struct {
	labels map[string]string
	value  float64
}

// counterFamilySeries reads every series of one counter family from the default registry,
// which is where every hoarddb_ metric is registered. A family nothing has observed reads as
// no series.
func counterFamilySeries(t *testing.T, name string) []labelledSeries {
	t.Helper()
	gathered, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gathering the default registry: %v", err)
	}
	var series []labelledSeries
	for _, family := range gathered {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			series = append(series, labelledSeries{labels: labels, value: metric.GetCounter().GetValue()})
		}
	}
	return series
}

// ringOperationVerbs reads hoarddb_ring_operations_total as verb -> count.
func ringOperationVerbs(t *testing.T) map[string]float64 {
	t.Helper()
	verbs := map[string]float64{}
	for _, series := range counterFamilySeries(t, "hoarddb_ring_operations_total") {
		verbs[series.labels["verb"]] = series.value
	}
	return verbs
}

// TestOneKeyedReadCountsItsVerbOnce: one RING_KEYED get moves the get verb by one and every
// other verb not at all. The verb is the operation class the handler admitted, not the
// frame's opcode: all three ring paths admit through one hook, and the verbs are a closed set
// of 18.
func TestOneKeyedReadCountsItsVerbOnce(t *testing.T) {
	_, bucket, c := ringComposeServer(t)
	insert := ringHeader(bucket, cluster.OpInsert, "ada")
	insert.IDValue = ringTyped("ada")
	if reply := ringKeyed(t, c, wire.RingKeyedRequest{Op: insert}); reply.WriteOutcome != "applied" {
		t.Fatalf("insert reply %+v", reply)
	}

	before := ringOperationVerbs(t)
	read := wire.RingRead{Class: wire.RingClassGet, BucketID: bucket.BucketID, DeclVersion: bucket.DeclVersion,
		SchemaVersionSeen: bucket.SchemaVersionSeen, EncID: insert.EncID}
	if got := ringKeyed(t, c, wire.RingKeyedRequest{Read: &read}); got.Found == nil || !*got.Found {
		t.Fatalf("get reply %+v", got)
	}
	after := ringOperationVerbs(t)

	if _, ok := after["get"]; !ok {
		t.Fatalf("hoarddb_ring_operations_total has no verb=\"get\" series: %v", after)
	}
	for verb, count := range after {
		want := 0.0
		if verb == "get" {
			want = 1
		}
		if moved := count - before[verb]; moved != want {
			t.Errorf("hoarddb_ring_operations_total{verb=%q} moved by %v, want %v", verb, moved, want)
		}
	}
}

// ringRefusalCodes reads hoarddb_ring_refusals_total as code -> count.
func ringRefusalCodes(t *testing.T) map[string]float64 {
	t.Helper()
	codes := map[string]float64{}
	for _, series := range counterFamilySeries(t, "hoarddb_ring_refusals_total") {
		codes[series.labels["code"]] = series.value
	}
	return codes
}

// TestALoneRefusalCountsItsCode: a lone RING_KEYED refusal is counted with the code the client
// is told, and no other code moves. The refusal here is a read of a bucket id no bucket
// has, which answers the one denial text so the reply discloses nothing; the PERMISSION_DENIED
// code is that answer's, not the lookup's.
func TestALoneRefusalCountsItsCode(t *testing.T) {
	_, bucket, c := ringComposeServer(t)
	before := ringRefusalCodes(t)
	read := wire.RingRead{Class: wire.RingClassGet, BucketID: 1 << 63, DeclVersion: bucket.DeclVersion,
		SchemaVersionSeen: bucket.SchemaVersionSeen, EncID: ringHeader(bucket, wire.RingClassGet, "ada").EncID}
	payload, err := wire.EncodeRingKeyed(wire.RingKeyedRequest{Read: &read})
	if err != nil {
		t.Fatalf("encoding the keyed read: %v", err)
	}
	if frame := c.ringSend(transport.OpRingKeyed, payload); frame.Opcode != transport.OpError {
		t.Fatalf("a read of a bucket id no bucket has was answered %s, want OpError", frame.Opcode)
	}

	after := ringRefusalCodes(t)
	if moved := after["PERMISSION_DENIED"] - before["PERMISSION_DENIED"]; moved != 1 {
		t.Errorf("hoarddb_ring_refusals_total{code=\"PERMISSION_DENIED\"} moved by %v for one refusal, want 1", moved)
	}
	for code, count := range after {
		if code == "PERMISSION_DENIED" {
			continue
		}
		if moved := count - before[code]; moved != 0 {
			t.Errorf("hoarddb_ring_refusals_total{code=%q} moved by %v for one lone refusal, want 0", code, moved)
		}
	}
}

// TestARefusedBatchOperationCountsItsCodeWhileTheFrameAnswers: one RING_BATCH carrying two
// refused operations and one good one counts two refusals and is still answered RING_REPLY.
// A batch's frame is not an error frame, so counting refusals at the frame would miss them
// (sizing finding 4b).
func TestARefusedBatchOperationCountsItsCodeWhileTheFrameAnswers(t *testing.T) {
	_, bucket, c := ringComposeServer(t)
	unknown := func(id string) cluster.Op {
		op := ringHeader(bucket, cluster.OpInsert, id)
		op.BucketID = 1 << 63
		op.IDValue = ringTyped(id)
		return op
	}
	good := ringHeader(bucket, cluster.OpInsert, "ada")
	good.IDValue = ringTyped("ada")
	ops := []cluster.Op{unknown("one"), good, unknown("two")}

	before := ringRefusalCodes(t)
	payload, err := wire.EncodeRingBatch(wire.RingBatchRequest{Ops: ops})
	if err != nil {
		t.Fatalf("encoding the batch: %v", err)
	}
	frame := c.ringSend(transport.OpRingBatch, payload)
	if frame.Opcode != transport.OpRingReply {
		t.Fatalf("the batch was answered %s, want RING_REPLY: a refused operation is an answer, not a frame error", frame.Opcode)
	}
	after := ringRefusalCodes(t)

	if moved := after["PERMISSION_DENIED"] - before["PERMISSION_DENIED"]; moved != 2 {
		t.Errorf("hoarddb_ring_refusals_total{code=\"PERMISSION_DENIED\"} moved by %v for two refused operations in one batch, want 2", moved)
	}
}
