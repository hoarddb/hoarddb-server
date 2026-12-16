package cli

import (
	"fmt"

	"github.com/hoarddb/hoarddb-go/ring"
)

// databaseDurability is the durability word a --json result carries: the server sends "" for a durable database.
func databaseDurability(sent string) string {
	if sent == "" {
		return "durable"
	}
	return sent
}

// declaredFieldRows is the --json field table of a bucket: the declared fields in declaration order
// without _id_, each with `of` and `aggregates` only when it has them. Never nil, so an empty table is [].
func declaredFieldRows(info ring.BucketInfo) []any {
	rows := make([]any, 0, len(info.Fields))
	for _, field := range info.Fields {
		if field.Name == "_id_" {
			continue
		}
		row := map[string]any{"name": field.Name, "type": field.Type}
		if field.Of != "" {
			row["of"] = field.Of
		}
		var aggregates []any
		for _, aggregate := range info.Aggregates {
			if aggregate.Store != field.Name {
				continue
			}
			entry := map[string]any{"kind": aggregate.Kind, "state": aggregate.State}
			if aggregate.Field != "" {
				entry["field"] = aggregate.Field
			}
			if aggregate.By != "" {
				entry["by"] = aggregate.By
			}
			aggregates = append(aggregates, entry)
		}
		if aggregates != nil {
			row["aggregates"] = aggregates
		}
		rows = append(rows, row)
	}
	return rows
}

// bucketResult is the --json declaration of a bucket, shared by create, alter and describe bucket.
// The id is the 16-hex string the text prints. `expires` is absent when the bucket expires nothing.
func bucketResult(info ring.BucketInfo) map[string]any {
	result := map[string]any{"database": info.Database, "bucket": info.Name, "id": fmt.Sprintf("%016x", info.ID),
		"state": info.State, "declaration_version": info.DeclVersion, "fields": declaredFieldRows(info)}
	if info.ExpireField != "" || len(info.ExpireStores) > 0 {
		stores := make([]any, 0, len(info.ExpireStores))
		for _, store := range info.ExpireStores {
			stores = append(stores, map[string]any{"field": store.Field, "path": store.Path})
		}
		expires := map[string]any{"stores": stores, "pending": info.ExpirePending, "pending_more": info.ExpirePendingMore}
		if info.ExpireField != "" {
			expires["field"] = info.ExpireField
		}
		result["expires"] = expires
	}
	return result
}

// withBucketName fills the location a server reply may leave out, so a result always names its bucket.
func withBucketName(info ring.BucketInfo, database, name string) ring.BucketInfo {
	if info.Database == "" {
		info.Database = database
	}
	if info.Name == "" {
		info.Name = name
	}
	return info
}
