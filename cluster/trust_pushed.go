package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/hoarddb/hoarddb-server/transport"
)

// IdentityFileName is the file in a node's data directory that records the cluster identity the
// node is bound to: the key id of the anchor whose genesis record it first accepted.
const IdentityFileName = "cluster.identity"

// identityFileMagic heads the file, so a file that is something else is refused by name.
const identityFileMagic = "hoarddb cluster identity v1\n"

// readBoundIdentity reads the identity the node at dir is bound to, "" when it is bound to none.
func readBoundIdentity(dir string) (string, error) {
	path := filepath.Join(dir, IdentityFileName)
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read %s: %w", path, err)
	}
	keyID, ok := strings.CutPrefix(string(raw), identityFileMagic)
	if !ok {
		return "", fmt.Errorf("%s is not a cluster identity file: it does not start with %q. Move it aside and start the node again", path, strings.TrimSpace(identityFileMagic))
	}
	keyID = strings.TrimSpace(keyID)
	if _, err := transport.ParseFingerprint(keyID); err != nil {
		return "", fmt.Errorf("%s holds %q, which is not a key id: %w. Move it aside and start the node again", path, keyID, err)
	}
	return keyID, nil
}

// writeBoundIdentity records keyID as the identity the node at dir is bound to, durably: the file is
// written beside its final name, synced, renamed and the directory synced.
func writeBoundIdentity(dir, keyID string) error {
	path := filepath.Join(dir, IdentityFileName)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("record the cluster identity in %s: %w", path, err)
	}
	_, writeErr := f.WriteString(identityFileMagic + keyID + "\n")
	syncErr := f.Sync()
	if err := errors.Join(writeErr, syncErr, f.Close()); err != nil {
		return fmt.Errorf("record the cluster identity in %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("record the cluster identity in %s: %w", path, err)
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("record the cluster identity in %s: %w", path, err)
	}
	return errors.Join(d.Sync(), d.Close())
}

// ReadBoundIdentity is the cluster identity the node whose Raft directory is dir bound itself to,
// "" when it is bound to none: what a node still opening, before its Raft exists, holds a pushed
// ledger to.
func ReadBoundIdentity(dir string) (string, error) { return readBoundIdentity(dir) }

// CheckPushedLedger is the part of AcceptPushedLedger that needs no Raft: the ledger replays from a
// genesis record signed by the anchor whose key id is expected (or by its own anchor when expected
// is empty), and names asker with askerKey. It returns the replayed table and the anchor's key id.
func CheckPushedLedger(l Ledger, asker, askerKey, expected string) (TrustTable, string, error) {
	anchor := expected
	if anchor == "" {
		record, err := VerifyGenesis(l.Genesis, l.GenesisSig)
		if err != nil {
			return TrustTable{}, "", err
		}
		anchor = KeyID(record.AnchorKey)
	}
	table, err := ReplayLedger(l, anchor)
	if err != nil {
		return TrustTable{}, "", err
	}
	row, named := table.Member(asker)
	if !named || row.KeyID() != askerKey {
		held := "no key"
		if named {
			held = "key " + row.KeyID()
		}
		return TrustTable{}, "", &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
			"refused the ledger %s pushed: it authenticated with key %s, and the ledger it sent holds %s for %s. Nothing was changed on this node", asker, askerKey, held, asker)}
	}
	return table, anchor, nil
}

// expectedIdentity is the anchor a pushed ledger must be signed by, and where that requirement
// comes from: the node's own genesis record, the identity it was started with, or the identity
// it bound itself to. "" means the node accepts the first cluster that admits it.
func (r *Raft) expectedIdentity() (keyID, source string) {
	switch {
	case r.diskAnchor != "":
		return r.diskAnchor, "the genesis record in its own log"
	case r.cfg.ClusterIdentity != "":
		return r.cfg.ClusterIdentity, "--cluster-identity"
	case r.boundIdentity.Load() != nil:
		return *r.boundIdentity.Load(), "the cluster it first joined (" + IdentityFileName + ")"
	}
	return "", ""
}

// Receptive reports whether this node takes a connection from a key it does not know yet, to hear
// a pushed ledger on the identity channel: a node the cluster has not reached since it opened, a
// joiner or a restarted member. Every other channel still refuses such a key (AdmitPeer).
func (r *Raft) Receptive() bool { return !r.reached() }

// reached reports whether the cluster has reached this node: the state it applied since it opened
// commits this node's own row under this node's own key. Applying an entry or a snapshot is not
// enough. A member the cluster removed still holds a genuine ledger prefix that names it; pushed
// first, it opens this node's Raft channel to that member, which can then replicate the state it
// last held. That state cannot commit this node's row (a removed non-voter signs nothing the state
// machine accepts), so the node stays receptive and still judges the genuine leader's push, and a
// conflict between the two still fails closed (owner ruling 2026-11-24). Once reached it stays
// reached: a later replace-node that re-keys this row does not reopen the window on the old process.
// Without VerifyKeys (the development mode) the row alone is enough, since no key is held anyway.
func (r *Raft) reached() bool {
	if r.reachedOnce.Load() {
		return true
	}
	if !r.fsm.live.Load() {
		return false
	}
	r.fsm.mu.RLock()
	at, member := r.fsm.state.memberIndex(r.cfg.NodeID)
	own := member && (!r.cfg.VerifyKeys || bytes.Equal(r.fsm.state.Members[at].PublicKey, r.publicKey()))
	r.fsm.mu.RUnlock()
	if own {
		r.reachedOnce.Store(true)
	}
	return own
}

// AcceptPushedLedger is what a node does with the admission ledger a leader pushed it in an
// identity request (replication admission spec 4.5). The ledger must replay from a genesis record
// signed by the anchor this node expects (expectedIdentity), or by any anchor when it expects none;
// it must extend the ledger this node's own log holds and the ledger it accepted from an earlier
// push, so the holder of a key the cluster has since removed cannot push an older genuine ledger
// and be believed again; and it must name asker with the key the asker's connection
// authenticated with. Then its keys are what this node believes of its peers
// until the cluster reaches it, and a node that expected no identity is bound to this one.
func (r *Raft) AcceptPushedLedger(asker, askerKey string, l Ledger) error {
	if !r.Receptive() {
		return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf("node %s already follows its cluster, so it takes no pushed ledger", r.cfg.NodeID)}
	}
	r.pushMu.Lock()
	defer r.pushMu.Unlock()
	if r.pushConflict {
		return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
			"refused the ledger %s pushed: node %s was pushed two conflicting ledgers and believes no pushed key until it is restarted. %s", asker, r.cfg.NodeID, pushConflictFix)}
	}
	want, source := r.expectedIdentity()
	if want != "" {
		if record, err := VerifyGenesis(l.Genesis, l.GenesisSig); err == nil && KeyID(record.AnchorKey) != want {
			return otherClusterRefusal(r.cfg.NodeID, asker, l, want, source)
		}
	}
	table, anchor, err := CheckPushedLedger(l, asker, askerKey, want)
	if err != nil {
		var refusal *Error
		if errors.As(err, &refusal) && strings.HasPrefix(refusal.Message, "refused the ledger") {
			return err
		}
		return fmt.Errorf("the ledger %s pushed does not verify: %w", asker, err)
	}
	if err := extendsLedger(r.diskLedger, l, "this node's own log holds"); err != nil {
		return err
	}
	if err := extendsLedger(r.pushedLedger, l, "an earlier push gave this node"); err != nil {
		if extendsLedger(l, r.pushedLedger, "") == nil {
			return err // an older prefix of the accepted ledger: refused, and the accepted one stays
		}
		return r.conflictingPush(asker, l)
	}
	if want == "" {
		if err := writeBoundIdentity(r.cfg.Dir, anchor); err != nil {
			return err
		}
		r.boundIdentity.Store(&anchor)
		if r.cfg.OnBound != nil {
			r.cfg.OnBound(anchor)
		}
	}
	r.pushedLedger, r.pushedBy = l, asker
	r.pushed.Store(&table)
	return nil
}

// pushConflictFix is what the operator does about two conflicting pushes.
const pushConflictFix = "Stop this node, start it again with --cluster-identity set to the cluster's identity (a member prints it at start-up), " +
	"then run 'join <node>@<host:port> --key-id <key id>' (or 'replace-node <node> --with <node>@<host:port>') for it again on a member of that cluster"

// conflictingPush is the answer to a push that conflicts with the accepted one: neither continues
// the other, so one of the two senders holds a key the cluster has removed, and this node cannot
// tell which. It fails closed (owner ruling 2026-11-24): it drops the pushed table, believes only its
// own disk's keys (none on a fresh joiner), takes no further push until it is restarted, and says
// so once, naming both senders, the entry where the ledgers part, and the fix.
func (r *Raft) conflictingPush(asker string, l Ledger) error {
	where := "their genesis records"
	if bytes.Equal(r.pushedLedger.Genesis, l.Genesis) {
		n := 0
		for n < len(l.Entries) && n < len(r.pushedLedger.Entries) && bytes.Equal(appendLedgerEntries(l.Entries[n:n+1]), appendLedgerEntries(r.pushedLedger.Entries[n:n+1])) {
			n++
		}
		where = fmt.Sprintf("ledger entry %d", n)
	}
	text := fmt.Sprintf("node %s was pushed conflicting ledgers by %s and by %s: they part at %s, and neither continues the other, so one sender holds a key "+
		"the cluster has removed. This node now believes neither and takes no push until it is restarted. %s", r.cfg.NodeID, r.pushedBy, asker, where, pushConflictFix)
	r.pushed.Store(nil)
	r.pushedLedger, r.pushedBy, r.pushConflict = Ledger{}, "", true
	r.cfg.Logger.Warn(text)
	return &Error{Code: CodeClusterMismatch, Message: "refused: " + text}
}

// extendsLedger refuses a pushed ledger that is not own with entries after it (own empty: nothing
// to continue): one cut short or forked would name members the cluster has removed, or replace
// keys. where says what own is, for the refusal.
func extendsLedger(own, l Ledger, where string) error {
	if len(own.Genesis) == 0 {
		return nil
	}
	if !bytes.Equal(own.Genesis, l.Genesis) || len(l.Entries) < len(own.Entries) {
		return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
			"refused a pushed ledger of %d entries: %s %d entries of this cluster's ledger, and the pushed one does not continue them", len(l.Entries), where, len(own.Entries))}
	}
	if !bytes.Equal(appendLedgerEntries(own.Entries), appendLedgerEntries(l.Entries[:len(own.Entries)])) {
		return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
			"refused a pushed ledger: its first %d entries differ from the ones %s", len(own.Entries), where)}
	}
	return nil
}

// otherClusterRefusal is the answer to a ledger of a cluster this node is not bound to.
func otherClusterRefusal(self, asker string, l Ledger, want, source string) error {
	got := "an unreadable genesis record"
	if record, err := VerifyGenesis(l.Genesis, l.GenesisSig); err == nil {
		got = "cluster " + KeyID(record.AnchorKey)
	}
	return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
		"refused %s: it asked node %s to join %s, and %s is bound to cluster %s by %s. "+
			"To join another cluster, stop %s, move its data directory aside (keep it) and start it again on an empty one", asker, self, got, self, want, source, self)}
}
