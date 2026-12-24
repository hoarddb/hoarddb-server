package wire

import (
	"errors"
	"fmt"
	"strings"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The refusal texts of the membership node-side plan. Each names the thing, then the exact
// statement or key that fixes it; every statement it quotes is one the CLI grammar accepts
// (cli.TestOneGrammarForEveryQuotedFix).

func membershipRefusal(code cluster.Code, format string, args ...any) error {
	return &cluster.Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// filled is a refusal text whose placeholders (<node>, <addr>) stay in the source, so the CLI's
// grammar guard parses every statement the text quotes, and are replaced when the text is built.
func filled(code cluster.Code, template string, pairs ...string) error {
	return &cluster.Error{Code: code, Message: strings.NewReplacer(pairs...).Replace(template)}
}

// identityKeyBelongsToAnother: a node answered at addr, and says it is another node than the
// one named.
func identityKeyBelongsToAnother(id, addr, other string) error {
	return filled(cluster.CodeClusterMismatch,
		"cannot join <node>@<addr>: the node at <addr> says it is <other>, not <node>. Nothing was changed. "+
			"A node is joined under its own id (server.node_id): run 'nodes' to see the members and their addresses, "+
			"then retry with the id and the address of the node you mean, as 'join <node>@<addr> --key-id <key id>'",
		"<node>", id, "<addr>", addr, "<other>", other)
}

// identityHoldsOwnCluster: the node holds Raft state and names no cluster.
func identityHoldsOwnCluster(id, addr string) error {
	return filled(cluster.CodeClusterMismatch,
		"cannot join <node>@<addr>: it has bootstrapped a cluster of its own, or another node's Raft reached it first (it holds Raft state and names no cluster), "+
			"so joining it here would run two clusters from one data directory, or run this one on a term nobody here set. Stop <node>, start it on a fresh data directory "+
			"with hash_ring.seed_nodes naming this cluster, then retry 'join <node>@<addr> --key-id <key id>'",
		"<node>", id, "<addr>", addr)
}

// identityHoldsStateWithoutRow refuses a node with no row that holds Raft state and names this
// cluster: the state may be left from a join that did not finish, or sent by a removed member, so
// it is started over on an empty data directory, which gives it a new key and so a new key id.
func identityHoldsStateWithoutRow(id, addr string) error {
	return filled(cluster.CodeClusterMismatch,
		"cannot join <node>@<addr>: it holds Raft state of this cluster but has no row in it, so that state is not one this cluster vouches for "+
			"(it may be left from a join that did not finish, or sent by a removed member), and joining it would run this cluster on a log nobody here wrote. Nothing was changed. "+
			"Stop <node>, move its data directory (storage.data_dir, HOARDDB_DATA_DIR) aside, start it on an empty one, "+
			"then run 'join <node>@<addr> --key-id <key id>' with the key id on its new start-up line",
		"<node>", id, "<addr>", addr)
}

// identityAddressDiffers: the node advertises an address other than the one typed.
func identityAddressDiffers(id, typed, advertised string) error {
	return filled(cluster.CodeInvalidArgument,
		"cannot join <node>@<typed>: <node> advertises <addr> (cluster.advertise, else cluster.listen), and its peers will dial that. "+
			"Run 'join <node>@<addr> --key-id <key id>', or set cluster.advertise on <node> to <typed> and restart it",
		"<node>", id, "<typed>", typed, "<addr>", advertised)
}

// identityClientAddrRefused: the node published a client address the cluster would refuse.
func identityClientAddrRefused(id, addr, client string, cause error) error {
	return filled(cluster.CodeInvalidArgument,
		"cannot join <node>@<addr>: <node> published the client address <client> and the cluster refuses it (<cause>). Nothing was changed. "+
			"Set tcp.advertise on <node> to host:port on the machine it runs on, restart it, then run 'join <node>@<addr> --key-id <key id>'",
		"<node>", id, "<addr>", addr, "<client>", client, "<cause>", cause.Error())
}

// identityUnreachable: the node did not answer the identity request.
func identityUnreachable(id, addr string, cause error) error {
	var refusal *transport.WireError
	if errors.As(cause, &refusal) && strings.Contains(refusal.Message, errStarting.Error()) {
		return &unreachableError{cause: cause, err: filled(cluster.CodeUnavailable,
			"cannot join <node>@<addr>: <node> is still starting and cannot answer yet. Nothing was changed. "+
				"Wait a few seconds, then run 'join <node>@<addr> --key-id <key id>' again",
			"<node>", id, "<addr>", addr)}
	}
	return &unreachableError{cause: cause, err: filled(cluster.CodeUnavailable,
		"cannot join <node>@<addr>: <addr> did not answer the identity request (<cause>). Nothing was changed. "+
			"Check that <node> is running with cluster.enabled: true and that <addr> is reachable from this node. "+
			"If it is running, it may belong to another cluster (a node answers only the cluster it joined, or the one its --cluster-identity names), "+
			"and then it refuses this node's connection before it can answer: start <node> on a fresh data directory, then retry 'join <node>@<addr> --key-id <key id>'",
		"<node>", id, "<addr>", addr, "<cause>", fmt.Sprint(cause))}
}

// unreachableError is identityUnreachable's refusal with the cause that made it, so a readiness
// check can say in a few words why a member did not answer.
type unreachableError struct {
	err   error
	cause error
}

func (e *unreachableError) Error() string { return e.err.Error() }
func (e *unreachableError) Unwrap() error { return e.err }

// joinStateRangeRefused is the leader's refusal of a joiner that cannot act at the cluster's
// version. Nothing has been registered when it is returned. Before the committed cluster version
// exists the cluster's version is the leader's own Writes. A joiner whose range contains that
// version is admitted (cluster.JoinAdmits), so only one wholly below, wholly above or declaring no
// range is refused here.
func joinStateRangeRefused(id, addr, build string, joiner cluster.StateRange, version uint8) error {
	return joinRangeText(joinRefusal{
		ID: id, Addr: addr, Build: build, Joiner: joiner, Version: version,
		Release: cluster.ReleaseOf(version),
	})
}

// joinRefusal is the join rule's view of one refused joiner: what the text names, and the release
// table's answer for the cluster version (empty when the table records none).
type joinRefusal struct {
	ID, Addr, Build string
	Joiner, Leader  cluster.StateRange
	// Version is the cluster version the leader applied. When zero the text reads it from
	// Leader.Writes, which equals it for a leader that is not held (what the text tests build).
	Version uint8
	Release string
}

// joinRangeText words the refusal of a joiner that cannot act at the leader's version. The release
// is a field, not a lookup, so a test can name a release this build does not record yet.
func joinRangeText(r joinRefusal) error {
	id, addr, build, joiner, release := r.ID, r.Addr, r.Build, r.Joiner, r.Release
	version := r.Version
	if version == 0 {
		version = r.Leader.Writes
	}
	runs := "node <node> runs build " + build
	if build == "" {
		runs = "node <node> runs a build from before the version check"
	}
	// A joiner whose range contains the version is admitted (cluster.JoinAdmits), so what reaches
	// this text is one with no range, one wholly below the version, or one wholly above it.
	moreThanOneNewer := joiner != (cluster.StateRange{}) && joiner.Min > version
	switch {
	case joiner == (cluster.StateRange{}):
		runs += ", which sends no state version"
	case moreThanOneNewer:
		runs += fmt.Sprintf(", which supports cluster versions %d to %d and is more than one release newer than this cluster", joiner.Min, joiner.Max)
	default:
		runs += fmt.Sprintf(", which supports cluster versions %d to %d", joiner.Min, joiner.Max)
	}
	const retry = "then run 'join <node>@<addr> --key-id <key id>' again."
	var fix string
	switch {
	case moreThanOneNewer:
		fix = fmt.Sprintf("A cluster moves one release at a time: upgrade every member to the next release and finalize the cluster ('status upgrade', 'finalize to <n>'), one release at a time, until it runs version %d, "+
			"or start <node> on a build whose state_range includes %d (hoarddb-server -v prints state_range on each), ", joiner.Min, version) + retry
	case release != "":
		fix = "Upgrade <node> to " + release + " or later, " + retry
	default:
		fix = fmt.Sprintf("This build records no release for version %d: run hoarddb-server -v on a cluster member and start <node> on that build or later, ", version) + retry
	}
	parenthetical := ""
	if release != "" {
		parenthetical = " (first released in " + release + ")"
	}
	return filled(cluster.CodeClusterMismatch,
		fmt.Sprintf("cannot join <node>@<addr>: %s, and this cluster runs version %d%s. %s", runs, version, parenthetical, fix),
		"<node>", id, "<addr>", addr)
}

// identityOtherCluster is the CLUSTER_MISMATCH text for a node that belongs to another cluster.
func identityOtherCluster(id, addr string, theirs, ours [16]byte) error {
	return &cluster.Error{Code: cluster.CodeClusterMismatch, Message: cluster.CodeClusterMismatch.Text(cluster.CondClusterMismatch, map[string]string{
		"node": id, "node_cluster": fmt.Sprintf("%x", theirs[:4]), "this_cluster": fmt.Sprintf("%x", ours[:4]), "seed_addr": addr,
	})}
}

// AwaitingAdmissionNotice is the start-up warning of a cluster node that opened with no cluster state
// to join one, and the fix it names. The node cannot tell from its disk whether it is new or a member
// whose ring directory was moved aside, so it says what holds for both: it serves its peers only once
// a member admits it (the BUG-0870), the statement that admits a new node, and the one that brings
// back a member that lost its data.
func AwaitingAdmissionNotice(node, addr string) (notice, fix string) {
	return "this node holds no cluster state, so it serves its peers only once a member admits it",
		strings.NewReplacer("<node>", node, "<addr>", addr).Replace(
			"if <node> is a new node, run 'join <node>@<addr> --key-id <key id>' on any member; " +
				"if <node> was a member that lost its data, keep the ring directory you moved aside, wait until 'nodes' shows <node> down, " +
				"then run 'replace-node <node> --with <node>@<addr> --key-id <key id>' on any member; " +
				"if this is the first node, remove the other nodes from hash_ring.seed_nodes (HOARDDB_SEED_NODES) and restart; the first node lists nobody, or only itself; " +
				"<key id> is the key_id <node> logs on its start-up line")
}

// voterLostItsState refuses a retried join of a joining row that already votes when the node holds no
// Raft state (BUG-0870).
func voterLostItsState(id, addr string) error {
	return filled(cluster.CodeConflict,
		"cannot join <node>@<addr>: <node> is a voter of this cluster and the node at <addr> holds no cluster state, so it lost the Raft log it voted with. "+
			"Nothing was changed, and it stays out of the cluster. Run 'replace-node <node> --with <node>@<addr> --key-id <key id>' to bring it back under its own id: "+
			"it re-enters the cluster as a non-voter and pulls its slots from the other copies",
		"<node>", id, "<addr>", addr)
}
