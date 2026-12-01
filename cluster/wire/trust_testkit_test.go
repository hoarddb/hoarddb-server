package wire

import (
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// registerBody is REGISTER_MEMBER for m without its trust fields, which trusttest.Complete adds
// against the state the command meets: the production builder writes them itself and so cannot
// leave them out.
func registerBody(m cluster.Member) []byte {
	levels := cluster.BuildStateRange()
	var elems []byte
	elems = bsoncore.AppendStringElement(elems, "id", m.ID)
	elems = bsoncore.AppendInt64Element(elems, "incarnation", m.Incarnation)
	elems = bsoncore.AppendStringElement(elems, "data_addr", m.DataAddr)
	elems = bsoncore.AppendBooleanElement(elems, "witness", m.Witness)
	elems = bsoncore.AppendBinaryElement(elems, "placing_set", bsontype.BinaryGeneric, make([]byte, 1024))
	elems = bsoncore.AppendInt32Element(elems, "min_level", int32(levels.Min))
	elems = bsoncore.AppendInt32Element(elems, "max_level", int32(levels.Max))
	return bsoncore.BuildDocument(nil, elems)
}
