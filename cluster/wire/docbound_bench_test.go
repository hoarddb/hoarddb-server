package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// BenchmarkUpdateOfASmallDocument is the per-update cost of an owner update on a document of four
// small fields, which includes the key-only walk that measures the result against the document bound.
func BenchmarkUpdateOfASmallDocument(b *testing.B) {
	ctx := context.Background()
	node := u30iOpen(b, b.TempDir())
	u30iSchema(b, node)
	if _, err := node.Insert(ctx, u30iDB, "User", u30iUser("u1", "Ada", 36)); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := range b.N {
		if _, err := node.Update(ctx, UpdateRequest{Database: u30iDB, Bucket: "User", ID: "u1", Set: bson.D{{Key: "City", Value: []string{"Oslo", "Bergen"}[i%2]}}}); err != nil {
			b.Fatal(err)
		}
	}
}
