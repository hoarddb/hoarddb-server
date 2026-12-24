// Command dumpcheck fills a ring cluster with the release gate's population and reads a
// cluster back as canonical text, to compare a dump across releases. It never opens a dump file: a dump and
// restore are judged by comparing two clusters.
//
//	dumpcheck join   -addr a -nodes b@host:port=SHA256:<key id>,c@host:port=SHA256:<key id>   (no =key id for v1.1.0)
//	dumpcheck wait   -addr a,b,c -members 3
//	dumpcheck seed   -addr a -db app1 -copies 1 -expect-out expect.txt
//	dumpcheck oracle -addr a,b,c [-db app1] > cluster.txt
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/internal/dialtrust"
	"github.com/hoarddb/hoarddb-server/internal/dumpcheck"
	"github.com/hoarddb/hoarddb-server/internal/processlogin"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: dumpcheck wait|seed|oracle [flags]; run 'dumpcheck <verb> -h' for the flags")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintf(os.Stderr, "dumpcheck %s: %v\n", os.Args[1], err)
		os.Exit(1)
	}
}

// login is the connection every verb needs.
type login struct {
	addrs       string
	fingerprint string
	user        string
	password    string
}

func (l *login) register(flags *flag.FlagSet) {
	flags.StringVar(&l.addrs, "addr", "", "member client addresses, comma separated; the first answers keyed reads and writes")
	flags.StringVar(&l.fingerprint, "fingerprint", "", "pin the members' keys, SHA256:<hex> as the server prints it at start, one per member and comma separated; required when -addr is not this machine")
	flags.StringVar(&l.user, "user", "admin", "user")
	flags.StringVar(&l.password, "password", os.Getenv("HOARDDB_ROOT_PASSWORD"), "password (default $HOARDDB_ROOT_PASSWORD)")
}

// dial connects to every address. Without -fingerprint it skips certificate checks,
// which is allowed only for this machine: the gate starts its own loopback servers.
func (l *login) dial(ctx context.Context) ([]*ringclient.Client, error) {
	if err := dialtrust.Check("-addr", "-fingerprint", l.addrs, l.fingerprint); err != nil {
		return nil, err
	}
	var clients []*ringclient.Client
	for _, addr := range strings.Split(l.addrs, ",") {
		client, err := ringclient.Dial(ctx, ringclient.Options{Addr: addr, Login: processlogin.For(l.user, l.password), Fingerprints: dialtrust.Pins(l.fingerprint), Insecure: l.fingerprint == "", RequestTimeout: 2 * time.Minute})
		if err != nil {
			for _, opened := range clients {
				_ = opened.Close()
			}
			return nil, fmt.Errorf("dialling %s: %w", addr, err)
		}
		clients = append(clients, client)
	}
	return clients, nil
}

func run(verb string, args []string) error {
	ctx := context.Background()
	flags := flag.NewFlagSet("dumpcheck "+verb, flag.ContinueOnError)
	var connection login
	connection.register(flags)
	switch verb {
	case "wait":
		members := flags.Int("members", 3, "active voting members to wait for; 0 waits only until every address signs in (a node that is not in a cluster)")
		timeout := flags.Duration("timeout", 3*time.Minute, "how long to wait")
		if err := flags.Parse(args); err != nil {
			return err
		}
		return waitForMembers(ctx, connection, *members, *timeout)
	case "join":
		nodes := flags.String("nodes", "", "members to admit, as <node id>@<cluster address>[=<key id>], comma separated (the key id each node prints at start-up; leave it out for a v1.1.0 member)")
		timeout := flags.Duration("timeout", 2*time.Minute, "how long to wait for the first member to accept the login")
		if err := flags.Parse(args); err != nil {
			return err
		}
		return joinMembers(ctx, connection, strings.Split(*nodes, ","), *timeout)
	case "seed":
		database := flags.String("db", "app", "database to create and fill")
		copies := flags.Int("copies", 1, "the database's number of copies")
		documents := flags.Int("documents", 2000, "documents in the Big bucket")
		expectOut := flags.String("expect-out", "", "append the EXPECT lines (documents per bucket) to this file")
		if err := flags.Parse(args); err != nil {
			return err
		}
		return seed(ctx, connection, *database, int32(*copies), *documents, *expectOut)
	case "oracle":
		databases := flags.String("db", "", "read only these databases, comma separated")
		if err := flags.Parse(args); err != nil {
			return err
		}
		clients, err := connection.dial(ctx)
		if err != nil {
			return err
		}
		defer closeAll(clients)
		oracle := dumpcheck.Oracle{Members: clients}
		if *databases != "" {
			oracle.Databases = strings.Split(*databases, ",")
		}
		return oracle.Read(ctx, os.Stdout)
	}
	return fmt.Errorf("unknown verb %q: use join, wait, seed or oracle", verb)
}

func closeAll(clients []*ringclient.Client) {
	for _, client := range clients {
		_ = client.Close()
	}
}

func seed(ctx context.Context, connection login, database string, copies int32, documents int, expectOut string) error {
	clients, err := connection.dial(ctx)
	if err != nil {
		return err
	}
	defer closeAll(clients)
	seeder := &dumpcheck.Seeder{Client: clients[0], Database: database, Copies: copies, Documents: documents, Log: os.Stdout}
	counts, err := seeder.Seed(ctx)
	if err != nil {
		return err
	}
	if expectOut == "" {
		_, err = fmt.Print(dumpcheck.Expectations(counts))
		return err
	}
	file, err := os.OpenFile(expectOut, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("opening %s: %w", expectOut, err)
	}
	_, writeErr := file.WriteString(dumpcheck.Expectations(counts))
	return errors.Join(writeErr, file.Close())
}

// waitForMembers dials every address until each answers and its topology shows the wanted
// number of active data members, all voters.
func waitForMembers(ctx context.Context, connection login, members int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		last = membersReady(ctx, connection, members)
		if last == nil {
			return nil
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("the cluster at %s did not show %d active voting members within %s: %w", connection.addrs, members, timeout, last)
}

func membersReady(ctx context.Context, connection login, members int) error {
	clients, err := connection.dial(ctx)
	if err != nil {
		return err
	}
	defer closeAll(clients)
	if members == 0 {
		return nil
	}
	for index, client := range clients {
		view, err := client.Topology(ctx, nil)
		if err != nil {
			return fmt.Errorf("member %d: %w", index, err)
		}
		active := 0
		for _, member := range view.Members {
			if member.State == "active" && member.Voter {
				active++
			}
		}
		if active < members {
			return fmt.Errorf("member %d sees %d active voting members", index, active)
		}
		// A read needs a quorum, so a member that answers one is past the cluster's first
		// election and lease.
		if _, err := client.ShowDatabases(ctx, ringclient.PageRequest{Limit: 1}); err != nil {
			return fmt.Errorf("member %d does not answer a read yet: %w", index, err)
		}
	}
	return nil
}

// parseJoinNode splits "<node id>@<cluster address>[=<key id>]". The key id is empty for a v1.1.0
// member: that server rejects a join request that sets key_id, and this tree's server requires it.
func parseJoinNode(node string) (id, addr, keyID string, err error) {
	member, keyID, _ := strings.Cut(node, "=")
	id, addr, ok := strings.Cut(member, "@")
	if !ok {
		return "", "", "", fmt.Errorf("-nodes takes <node id>@<cluster address>[=<key id>], the key id the node prints at start-up (none for a v1.1.0 member), and got %q", node)
	}
	return id, addr, keyID, nil
}

// joinMembers admits each node through the first address, once that member has made the
// cluster's first administrator and accepts the login. A 1.1 member that started with seeds
// serves its peers only once a member admits it.
func joinMembers(ctx context.Context, connection login, nodes []string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var clients []*ringclient.Client
	var err error
	for {
		clients, err = connection.dial(ctx)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the first member did not accept the login within %s: %w", timeout, err)
		}
		time.Sleep(time.Second)
	}
	defer closeAll(clients)
	for _, node := range nodes {
		id, addr, keyID, parseErr := parseJoinNode(node)
		if parseErr != nil {
			return parseErr
		}
		for {
			_, err := clients[0].Join(ctx, id, addr, keyID, false)
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("joining %s at %s: %w", id, addr, err)
			}
			time.Sleep(time.Second)
		}
	}
	return nil
}
