package cli

import (
	"context"
	"strings"
	"testing"
	"time"
)

// TestFirstBucketOnAThreeMemberCluster runs the quickstart's first statements, the ones
// scripts/docker-smoke.sh sends to a three-node cluster, through each member: create the
// database, use it, create its first bucket, insert, read back. The first bucket's
// declaration is a write to the database's _buckets system bucket, so a member that cannot
// admit that write fails the quickstart at its third line.
func TestFirstBucketOnAThreeMemberCluster(t *testing.T) {
	nodes := startDumpCluster(t, dumpClusterOptions{})
	for index, node := range nodes {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		session := NewRingSession(ringAPIAt(t, node.driver, "root", dumpClusterPassword))
		database := "smoke" + string(rune('a'+index))
		got := u52Transcript(t, ctx, session,
			"create database "+database,
			"use "+database,
			"create bucket docs { Name string }",
			`db.docs.insert({_id_: "ada", Name: "Ada"})`,
			`db.docs["ada"].get()`)
		if !strings.Contains(got, "Ada") {
			t.Errorf("through %s the document was not read back:\n%s", node.id, got)
		}
	}
}
