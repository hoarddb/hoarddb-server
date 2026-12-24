package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/hoarddb/hoarddb-server/internal/dialtrust"
	"io"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// target is the node and bucket a subcommand talks to.
type target struct {
	addr        string
	database    string
	bucket      string
	user        string
	password    string
	login       *ring.Login // one per process: every dial shares the keys it derives once
	fingerprint string
	insecure    bool
	timeout     time.Duration
	// buffered makes the drill's database a buffered one (the write acknowledges before its fsync).
	buffered bool
}

// register adds the flags every subcommand that reaches a node shares.
func (t *target) register(flags *flag.FlagSet) {
	flags.StringVar(&t.addr, "addr", "", "node address host:port (required)")
	flags.StringVar(&t.database, "db", "drilldb", "database name")
	flags.StringVar(&t.bucket, "bucket", "Writes", "bucket name")
	flags.StringVar(&t.fingerprint, "fingerprint", "", "pin the node's certificate fingerprint (SHA256:...)")
	flags.BoolVar(&t.insecure, "insecure", false, "skip certificate verification (a node you started yourself on loopback)")
	flags.BoolVar(&t.buffered, "buffered", false, "the drill's database is buffered: create it so (write --create) and judge per-writer prefix survival instead of every acknowledged write")
	flags.DurationVar(&t.timeout, "timeout", 5*time.Second, "deadline of one request")
}

func (t *target) validate(command string) error {
	t.user = envOr("DURABILITY_DRILL_USER", "admin")
	t.password = envOr("DURABILITY_DRILL_PASSWORD", os.Getenv("HOARDDB_ROOT_PASSWORD"))
	switch {
	case t.addr == "":
		return fmt.Errorf("--addr is required, for example: durabilitydrill %s --addr 127.0.0.1:7433 --insecure", command)
	case t.password == "":
		return errors.New("no password: export DURABILITY_DRILL_PASSWORD (or HOARDDB_ROOT_PASSWORD) before running")
	case !t.insecure && t.fingerprint == "":
		return errors.New("pass --fingerprint SHA256:... from the node's startup log, or --insecure for a node you started yourself on loopback")
	}
	if t.insecure {
		if err := dialtrust.Check("--addr", "--fingerprint", t.addr, t.fingerprint); err != nil {
			return err
		}
	}
	t.login = ring.NewLogin(t.user, t.password)
	return nil
}

func (t *target) dial(ctx context.Context) (*ring.Client, error) {
	dialCtx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	client, err := ring.Dial(dialCtx, ring.Options{
		Addr: t.addr, Login: t.login, Fingerprints: dialtrust.Pins(t.fingerprint), Insecure: t.insecure,
		DialTimeout: t.timeout, RequestTimeout: t.timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("connecting to %s: %w", t.addr, err)
	}
	return client, nil
}

// say prints one line of a subcommand's output; a line that could not be written is an error,
// because the wrapper script reads these lines.
func say(out io.Writer, format string, args ...any) error {
	if _, err := fmt.Fprintf(out, format, args...); err != nil {
		return fmt.Errorf("writing the output: %w", err)
	}
	return nil
}

func envOr(name, fallback string) string {
	if found := os.Getenv(name); found != "" {
		return found
	}
	return fallback
}

// errorCode names a failed request: the ring code of a refusal, TIMEOUT for a passed
// deadline, CONN for a connection that could not be made or was lost.
func errorCode(err error) string {
	var refusal *ring.Error
	switch {
	case errors.As(err, &refusal):
		return refusal.Code.String()
	case errors.Is(err, ring.ErrTooManyConnections):
		return "CONN"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		return "TIMEOUT"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "TIMEOUT"
	}
	return "CONN"
}

// classifyWrite turns an Insert's answer into a ledger outcome. Only "applied" with no
// error is an acknowledgement; applied_degraded, unknown, a refusal, a deadline and a lost
// connection all leave the write's fate open, so they are recorded as unknown.
func classifyWrite(answer ring.WriteResult, err error) (outcome, detail string) {
	if err != nil {
		return outcomeUnknown, errorCode(err)
	}
	if answer.Applied() {
		return outcomeAcked, ""
	}
	return outcomeUnknown, "outcome=" + answer.Outcome
}

// classifyReadError says what a failed Get means: NOT_FOUND is a conclusive absent; anything
// else is no answer yet, worth another try until the read's deadline.
func classifyReadError(err error) (state string, retry bool) {
	if errors.Is(err, ring.ErrNotFound) {
		return stateAbsent, false
	}
	return stateUnreadable, true
}

// isRefusal reports whether err is an answer from a live server (the connection still works).
func isRefusal(err error) bool {
	var refusal *ring.Error
	return errors.As(err, &refusal)
}

// runReady waits until the node answers DescribeNode with Serving "ok".
func runReady(args []string, out io.Writer) error {
	var node target
	flags := flag.NewFlagSet("ready", flag.ContinueOnError)
	node.register(flags)
	wait := flags.Duration("wait", 120*time.Second, "how long to keep trying")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("parsing ready flags: %w", err)
	}
	if err := node.validate("ready"); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	deadline := time.Now().Add(*wait)
	last := "no attempt was made"
	for time.Now().Before(deadline) && ctx.Err() == nil {
		serving, err := describeServing(ctx, &node)
		if err == nil && serving == "ok" {
			return say(out, "ready: %s is serving\n", node.addr)
		}
		if err != nil {
			last = err.Error()
		} else {
			last = "the node answered Serving: " + serving
		}
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
	return fmt.Errorf("%s was not serving within %s (last: %s). Read the server's log, then start it again on the same data directory", node.addr, *wait, last)
}

func describeServing(ctx context.Context, node *target) (string, error) {
	client, err := node.dial(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = client.Close() }() // one probe; the answer is already read
	requestCtx, cancel := context.WithTimeout(ctx, node.timeout)
	defer cancel()
	described, err := client.DescribeNode(requestCtx)
	if err != nil {
		return "", fmt.Errorf("describing the node: %w", err)
	}
	return described.Serving, nil
}

// createBucket makes the drill's database and bucket; both already existing is not an error.
func createBucket(ctx context.Context, node *target) error {
	client, err := node.dial(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }() // the create answers were already read
	requestCtx, cancel := context.WithTimeout(ctx, 6*node.timeout)
	defer cancel()
	if node.buffered {
		if err := createBufferedDatabase(requestCtx, client, node.database); err != nil {
			return err
		}
	} else if _, err := client.CreateDatabase(requestCtx, node.database, 0); err != nil && !isConflict(err) {
		return fmt.Errorf("creating database %q: %w", node.database, err)
	}
	fields := []ring.FieldDecl{
		{Name: "Round", Type: "int"}, {Name: "Writer", Type: "int"}, {Name: "Seq", Type: "int"},
		{Name: "Check", Type: "string"}, {Name: "Pad", Type: "string"},
	}
	if _, err := client.CreateBucket(requestCtx, node.database, node.bucket, fields); err != nil && !isConflict(err) {
		return fmt.Errorf("creating bucket %q in %q: %w", node.bucket, node.database, err)
	}
	return nil
}

// createBufferedDatabase creates the drill's database with replication factor 1 and buffered
// durability; a database that already exists is not an error.
func createBufferedDatabase(ctx context.Context, client *ring.Client, database string) error {
	if _, err := client.CreateDatabaseBuffered(ctx, database, 1, ""); err != nil && !isConflict(err) {
		return fmt.Errorf("creating buffered database %q: %w", database, err)
	}
	return nil
}

func isConflict(err error) bool {
	var refusal *ring.Error
	return errors.As(err, &refusal) && refusal.Code == ringwire.CodeConflict
}

// runWrite is the load of one round: --writers connections insert documents no other round
// or writer sends, until every connection is lost (the server was killed) or a signal
// arrives. Every write that was sent gets a ledger row.
func runWrite(args []string, out io.Writer) error {
	var node target
	flags := flag.NewFlagSet("write", flag.ContinueOnError)
	node.register(flags)
	ledgerPath := flags.String("ledger", "", "ledger file to append to (required)")
	round := flags.Int("round", 1, "round number; with the writer and a counter it makes every id unique")
	writers := flags.Int("writers", 4, "concurrent writers, each with its own connection")
	padBytes := flags.Int("pad", 256, "bytes of padding in each document")
	create := flags.Bool("create", false, "create the database and the bucket first if absent")
	syncEvery := flags.Duration("sync-every", 0, "call sync_database on the drill's database this often and record each call in --syncs (0 = never)")
	syncsPath := flags.String("syncs", "", "sync ledger file to append to (required with --sync-every)")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("parsing write flags: %w", err)
	}
	if err := node.validate("write"); err != nil {
		return err
	}
	switch {
	case *ledgerPath == "":
		return errors.New("write needs --ledger FILE, the file every sent write is recorded in")
	case *writers < 1 || *round < 1 || *padBytes < 0:
		return errors.New("--writers and --round must be at least 1 and --pad at least 0")
	case *syncEvery < 0 || (*syncEvery > 0 && *syncsPath == ""):
		return errors.New("--sync-every needs a positive duration and --syncs FILE, the file every sync_database call is recorded in, for example: --sync-every 1s --syncs syncs.csv")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if *create {
		if err := createBucket(ctx, &node); err != nil {
			return err
		}
	}
	ledger, err := openLedger(*ledgerPath)
	if err != nil {
		return err
	}
	var (
		wait  sync.WaitGroup
		lock  sync.Mutex
		acked int
		sent  int
	)
	load := writeLoad{round: *round, padBytes: *padBytes, marks: newAckMarks(*writers)}
	syncCtx, stopSyncer := context.WithCancel(ctx)
	defer stopSyncer()
	syncRows := make(chan []syncRow, 1)
	if *syncEvery > 0 {
		go func() { syncRows <- runSyncer(syncCtx, &node, *round, *syncEvery, load.marks) }()
	}
	for writer := 0; writer < *writers; writer++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			rows := writeUntilLost(ctx, &node, load, writer)
			lock.Lock()
			defer lock.Unlock()
			for _, row := range rows {
				sent++
				if row.Outcome == outcomeAcked {
					acked++
				}
			}
			if appendErr := writeLedger(ledger, rows, false); appendErr != nil && err == nil {
				err = appendErr
			}
		}()
	}
	wait.Wait()
	stopSyncer()
	var syncSummary string
	if *syncEvery > 0 {
		recorded := <-syncRows
		if syncErr := appendSyncs(*syncsPath, recorded); syncErr != nil && err == nil {
			err = syncErr
		}
		sentSyncs, confirmed, failed := syncCounts(recorded)
		syncSummary = fmt.Sprintf("; syncs: %d issued, %d confirmed, %d failed", sentSyncs, confirmed, failed)
	}
	if closeErr := ledger.Close(); closeErr != nil && err == nil {
		err = fmt.Errorf("closing the ledger %s: %w", *ledgerPath, closeErr)
	}
	if err != nil {
		return err
	}
	return say(out, "round %d: sent %d, acknowledged %d, unknown %d%s\n", *round, sent, acked, sent-acked, syncSummary)
}

// appendSyncs adds rows to the sync ledger, writing the header into a new file.
func appendSyncs(path string, rows []syncRow) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("opening the sync ledger: %w", err)
	}
	stat, err := file.Stat()
	if err != nil {
		return errors.Join(fmt.Errorf("reading the size of the sync ledger %s: %w", path, err), file.Close())
	}
	if err := errors.Join(writeSyncs(file, rows, stat.Size() == 0), file.Close()); err != nil {
		return fmt.Errorf("writing the sync ledger %s: %w", path, err)
	}
	return nil
}

// openLedger opens the ledger for append and writes the header into a new one.
func openLedger(path string) (*os.File, error) {
	ledger, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("opening the ledger: %w", err)
	}
	stat, err := ledger.Stat()
	if err == nil && stat.Size() == 0 {
		err = writeLedger(ledger, nil, true)
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("preparing the ledger %s: %w", path, err), ledger.Close())
	}
	return ledger, nil
}

// maxRefusalsInARow ends a writer whose every write a live server refuses: the load is not
// running, and the drill should say so instead of spinning.
const maxRefusalsInARow = 200

// writeLoad is what every writer of one round shares: the round, the size of a document, and the
// marks of acknowledged seqs a syncer reads.
type writeLoad struct {
	round    int
	padBytes int
	marks    *ackMarks
}

// writeUntilLost inserts one document after another on its own connection and returns a row
// for each. It stops when the connection is lost or the context ends.
func writeUntilLost(ctx context.Context, node *target, load writeLoad, writer int) []ledgerRow {
	client, err := node.dial(ctx)
	if err != nil {
		return nil // nothing was sent, so there is nothing to record
	}
	defer func() { _ = client.Close() }() // every answer that will come has been read
	bucket := client.Bucket(node.database, node.bucket)
	var rows []ledgerRow
	refused := 0
	for seq := int64(0); ctx.Err() == nil; seq++ {
		id := drillID(load.round, writer, seq)
		requestCtx, cancel := context.WithTimeout(ctx, node.timeout)
		answer, err := bucket.Insert(requestCtx, id, drillBody(load.round, writer, seq, id, load.padBytes))
		cancel()
		outcome, detail := classifyWrite(answer, err)
		if outcome == outcomeAcked {
			load.marks.record(writer, seq)
		}
		rows = append(rows, ledgerRow{Round: load.round, Writer: writer, Seq: seq, ID: id, Outcome: outcome, Detail: detail})
		switch {
		case err == nil:
			refused = 0
		case !isRefusal(err):
			return rows // the connection is gone or the deadline passed: the server was killed
		default:
			refused++
			if refused >= maxRefusalsInARow {
				return rows
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	return rows
}

// runRead reads back every id of the ledger, acknowledged or not, scans the whole bucket,
// asks the server for its count, and writes what it saw.
func runRead(args []string, out io.Writer) error {
	var node target
	flags := flag.NewFlagSet("read", flag.ContinueOnError)
	node.register(flags)
	ledgerPath := flags.String("ledger", "", "the ledger durabilitydrill write appended to (required)")
	outPath := flags.String("out", "", "observations file to write (required)")
	readers := flags.Int("readers", 8, "concurrent readers")
	patience := flags.Duration("patience", 30*time.Second, "how long one id is retried before it is recorded unreadable")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("parsing read flags: %w", err)
	}
	if err := node.validate("read"); err != nil {
		return err
	}
	if *ledgerPath == "" || *outPath == "" || *readers < 1 {
		return errors.New("read needs --ledger FILE and --out FILE, and --readers of at least 1")
	}
	rows, err := loadLedger(*ledgerPath)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	seen := observations{Gets: readEvery(ctx, &node, rows, *readers, *patience), ServerCount: -1}
	client, err := node.dial(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }() // the scan's answers were already read
	bucket := client.Bucket(node.database, node.bucket)
	if seen.Listed, err = scanBucket(ctx, &node, bucket); err != nil {
		return err
	}
	countCtx, cancel := context.WithTimeout(ctx, 6*node.timeout)
	defer cancel()
	if count, err := bucket.Count(countCtx, nil); err == nil {
		seen.ServerCount = count
	} else if err := say(out, "note: the server's own count was not read (%v); the scan and the Gets are the evidence\n", err); err != nil {
		return err
	}
	file, err := os.OpenFile(*outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("creating the observations file: %w", err)
	}
	if err := errors.Join(writeObservations(file, seen), file.Close()); err != nil {
		return fmt.Errorf("writing %s: %w", *outPath, err)
	}
	return say(out, "read %d ledger ids and listed %d ids in %s.%s\n", len(seen.Gets), len(seen.Listed), node.database, node.bucket)
}

// readEvery reads each ledger id with a Get and returns its state.
func readEvery(ctx context.Context, node *target, rows []ledgerRow, readers int, patience time.Duration) map[string]string {
	states := make(map[string]string, len(rows))
	var (
		lock sync.Mutex
		wait sync.WaitGroup
	)
	ids := make(chan string)
	for reader := 0; reader < readers; reader++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			var client *ring.Client
			defer func() {
				if client != nil {
					_ = client.Close() // every answer was already read
				}
			}()
			for id := range ids {
				var state string
				state, client = readOne(ctx, node, client, id, patience)
				lock.Lock()
				states[id] = state
				lock.Unlock()
			}
		}()
	}
	for _, row := range rows {
		ids <- row.ID
	}
	close(ids)
	wait.Wait()
	return states
}

// readOne reads id until a conclusive answer or the deadline, redialling after a lost
// connection. It returns the connection it ended with, nil when that one is broken.
func readOne(ctx context.Context, node *target, client *ring.Client, id string, patience time.Duration) (string, *ring.Client) {
	deadline := time.Now().Add(patience)
	for {
		state, retry, kept := readAttempt(ctx, node, client, id)
		client = kept
		if !retry || time.Now().After(deadline) || ctx.Err() != nil {
			return state, client
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func readAttempt(ctx context.Context, node *target, client *ring.Client, id string) (state string, retry bool, kept *ring.Client) {
	if client == nil {
		dialled, err := node.dial(ctx)
		if err != nil {
			return stateUnreadable, true, nil
		}
		client = dialled
	}
	requestCtx, cancel := context.WithTimeout(ctx, node.timeout)
	defer cancel()
	body, err := client.Bucket(node.database, node.bucket).Get(requestCtx, id)
	if err != nil {
		state, retry = classifyReadError(err)
		if retry && !isRefusal(err) {
			_ = client.Close() // broken; the next attempt dials again
			client = nil
		}
		return state, retry, client
	}
	check, checkOK := body.Lookup("Check").StringValueOK()
	pad, padOK := body.Lookup("Pad").StringValueOK()
	if !checkOK || !padOK || !bodyMatches(id, check, pad) {
		return stateMismatch, false, client
	}
	return statePresent, false, client
}

// scanBucket lists the whole bucket page by page and counts how often each id came back.
func scanBucket(ctx context.Context, node *target, bucket *ring.Bucket) (map[string]int, error) {
	listed := map[string]int{}
	page := ring.PageRequest{Limit: 1000, Fields: []string{"Seq"}}
	for {
		requestCtx, cancel := context.WithTimeout(ctx, 6*node.timeout)
		answer, err := bucket.List(requestCtx, nil, page)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("scanning %s.%s after %d ids: %w", node.database, node.bucket, len(listed), err)
		}
		for _, entry := range answer.Entries {
			listed[entry.ID]++
		}
		if !answer.More {
			return listed, nil
		}
		if len(answer.Cursor) == 0 {
			return nil, fmt.Errorf("scanning %s.%s: the server said there is more after %d ids and gave no cursor", node.database, node.bucket, len(listed))
		}
		page.Cursor = answer.Cursor
	}
}

// runJudge compares a ledger with an observations file and prints the report. It reaches no
// server. The error it returns after a failing report is errDrillFailed.
func runJudge(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("judge", flag.ContinueOnError)
	ledgerPath := flags.String("ledger", "", "the ledger durabilitydrill write appended to (required)")
	seenPath := flags.String("observations", "", "the file durabilitydrill read wrote (required)")
	database := flags.String("db", "drilldb", "database the drill wrote to, for the commands a failure prints")
	bucket := flags.String("bucket", "Writes", "bucket the drill wrote to, for the commands a failure prints")
	buffered := flags.Bool("buffered", false, "the database is buffered: an acknowledged write may be lost, but each writer's surviving writes must be a prefix of what it sent")
	syncsPath := flags.String("syncs", "", "the sync ledger durabilitydrill write --syncs appended to: every write acknowledged before a confirmed sync must be present (needs --buffered)")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("parsing judge flags: %w", err)
	}
	if *ledgerPath == "" || *seenPath == "" {
		return errors.New("judge needs --ledger FILE and --observations FILE, for example: durabilitydrill judge --ledger ledger.csv --observations seen.csv")
	}
	rows, err := loadLedger(*ledgerPath)
	if err != nil {
		return err
	}
	seen, err := loadObservations(*seenPath)
	if err != nil {
		return err
	}
	found, err := judge(rows, seen)
	if err != nil {
		return err
	}
	found.Database, found.Bucket = *database, *bucket
	if *buffered {
		found.Buffered = true
		found.Gaps = prefixGaps(rows, seen)
	}
	if *syncsPath != "" {
		if !*buffered {
			return errors.New("judge --syncs needs --buffered: sync_database is the buffered database's promise")
		}
		syncs, err := loadSyncs(*syncsPath)
		if err != nil {
			return err
		}
		if err := applySyncs(&found, rows, syncs, seen); err != nil {
			return err
		}
	}
	if err := found.print(out); err != nil {
		return err
	}
	if len(found.failures()) > 0 {
		return errDrillFailed
	}
	return nil
}

// errDrillFailed is a report that did not pass; the report itself was already printed.
var errDrillFailed = errors.New("the durability drill failed")

// runDelete removes one acknowledged document through the client. It exists to prove the
// drill can fail: after it, read and judge must report exactly that id missing.
func runDelete(args []string, out io.Writer) error {
	var node target
	flags := flag.NewFlagSet("delete-acknowledged", flag.ContinueOnError)
	node.register(flags)
	ledgerPath := flags.String("ledger", "", "the ledger to take the first acknowledged id from (required)")
	syncsPath := flags.String("syncs", "", "the sync ledger: take the first acknowledged id a confirmed sync covers, so the sync judge must fail")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("parsing delete-acknowledged flags: %w", err)
	}
	if err := node.validate("delete-acknowledged"); err != nil {
		return err
	}
	if *ledgerPath == "" {
		return errors.New("delete-acknowledged needs --ledger FILE")
	}
	rows, err := loadLedger(*ledgerPath)
	if err != nil {
		return err
	}
	victim, err := pickVictim(rows, *syncsPath)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*node.timeout)
	defer cancel()
	client, err := node.dial(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }() // the delete's answer was already read
	if _, err := client.Bucket(node.database, node.bucket).Delete(ctx, victim); err != nil {
		return fmt.Errorf("deleting %s: %w", victim, err)
	}
	return say(out, "deleted %s\n", victim)
}

// pickVictim is the first acknowledged id of the ledger, or with a sync ledger the first one a
// confirmed sync covers.
func pickVictim(rows []ledgerRow, syncsPath string) (string, error) {
	if syncsPath == "" {
		for _, row := range rows {
			if row.Outcome == outcomeAcked {
				return row.ID, nil
			}
		}
		return "", errors.New("the ledger holds no acknowledged write to delete")
	}
	syncs, err := loadSyncs(syncsPath)
	if err != nil {
		return "", err
	}
	covered, err := coveredWrites(rows, syncs)
	if err != nil {
		return "", err
	}
	for _, row := range rows {
		if covered[row.ID] {
			return row.ID, nil
		}
	}
	return "", errors.New("no write is covered by a confirmed sync, so there is none to delete. Run the round longer, or lower --sync-every")
}
