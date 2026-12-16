package storage

import (
	"encoding/binary"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// detectConflictsRecord names the decision these guards keep true; every failure names it.
const detectConflictsRecord = "the Badger conflict-detection decision record"

// TestNodeStoreOpensWithoutConflictDetection is the decision record's first guard: every store
// badgerOptions opens has Badger's conflict detection off.
func TestNodeStoreOpensWithoutConflictDetection(t *testing.T) {
	opts, err := badgerOptions(t.TempDir(), BadgerTuning{MemTableMB: 64}, nil)
	if err != nil {
		t.Fatalf("badgerOptions: %v", err)
	}
	if opts.DetectConflicts {
		t.Fatalf("badgerOptions returns DetectConflicts true: the node store must open with conflict detection off, "+
			"or a held snapshot keeps about 243 B of heap per committed batch (%s)", detectConflictsRecord)
	}
}

// badgerOpenCalls are the Badger calls that make an update transaction or a write batch, or read
// and write inside one DB.Update (Sequence, the merge operator): the decision record's
// DB.Update, DB.NewTransaction(true) and DB.NewWriteBatch, with their managed-mode forms.
// NewTransaction and NewTransactionAt count only when update is not the literal false.
var badgerOpenCalls = map[string]bool{
	"Update":               true,
	"NewTransaction":       true,
	"NewTransactionAt":     true,
	"NewWriteBatch":        true,
	"NewWriteBatchAt":      true,
	"NewManagedWriteBatch": true,
	"GetSequence":          true,
	"GetMergeOperator":     true,
}

// badgerCommitCalls commit a Badger transaction or write batch: the record's Txn.Commit and
// Txn.CommitWith, Txn.CommitAt, and WriteBatch.Flush. The names are common (storage.KVBatch has a
// Commit), so they count only on a receiver the package holds as a Badger transaction or batch.
var badgerCommitCalls = map[string]bool{
	"Commit":     true,
	"CommitWith": true,
	"CommitAt":   true,
	"Flush":      true,
}

// badgerOpensAnywhere are the opening calls whose names nothing but Badger uses, so they count in
// every non-test file, whether or not it imports Badger: a file can hold a *badger.DB through an
// interface or a field of another package's type.
var badgerOpensAnywhere = map[string]bool{
	"NewTransaction":       true,
	"NewTransactionAt":     true,
	"NewWriteBatch":        true,
	"NewWriteBatchAt":      true,
	"NewManagedWriteBatch": true,
}

// badgerReadCalls read through a Badger transaction. Inside badgerBatch they are refused on its
// transaction: the batch commits, so a read through it is a committed transaction that reads.
var badgerReadCalls = map[string]bool{"Get": true, "NewIterator": true, "NewKeyIterator": true}

// badgerTxnTypes are the Badger types a commit is made on.
var badgerTxnTypes = map[string]bool{"Txn": true, "WriteBatch": true}

// allowedBadgerUpdateSites are the functions that may make or commit a Badger update transaction,
// named "file:Receiver.Func" (or "file:Func"): the node store's batch and its never-committed
// overlay, and the bench instance's Put. Each commits only what storage.KVBatch carries, which
// has no read.
var allowedBadgerUpdateSites = map[string]bool{
	"storage/kv_badger.go:BadgerKV.NewBatch":   true,
	"storage/kv_badger.go:BadgerKV.NewOverlay": true,
	"storage/badger.go:BadgerInstance.Put":     true,
}

// The two types whose methods may hold an update transaction. badgerBatch may commit it but never
// read through it; badgerOverlay may read through it but never commit it.
const (
	batchReceiver   = "storage/kv_badger.go:badgerBatch"
	overlayReceiver = "storage/kv_badger.go:badgerOverlay"
)

// TestNoCommittedBadgerTransactionReads is the decision record's second guard. Conflict detection
// can only ever fire for a committed update transaction that read through itself, and the record
// turns it off because none exists. This fails when one could: a read method on KVBatch, a Commit
// on the overlay, or a Badger update transaction made or committed anywhere but the node store's
// batch.
func TestNoCommittedBadgerTransactionReads(t *testing.T) {
	batchType := reflect.TypeOf((*KVBatch)(nil)).Elem()
	var batchMethods []string
	for i := range batchType.NumMethod() {
		batchMethods = append(batchMethods, batchType.Method(i).Name)
	}
	if want := []string{"Commit", "Delete", "Discard", "Set"}; !slices.Equal(batchMethods, want) {
		t.Errorf("storage.KVBatch has methods %v, want exactly %v: a batch that can read is a committed "+
			"transaction that reads, which needs Badger's conflict detection back on (%s)", batchMethods, want, detectConflictsRecord)
	}
	if _, commits := reflect.TypeOf((*KVOverlay)(nil)).Elem().MethodByName("Commit"); commits {
		t.Errorf("storage.KVOverlay has a Commit method: an overlay reads through its own transaction, so committing "+
			"one needs Badger's conflict detection back on (%s)", detectConflictsRecord)
	}

	moduleRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolving the module root: %v", err)
	}
	packages, err := moduleGoFiles(moduleRoot)
	if err != nil {
		t.Fatalf("scanning the module for Badger update transactions: %v", err)
	}
	for _, site := range badgerUpdateSites(packages) {
		t.Errorf("%s: a Badger update transaction made or committed outside the node store's batch. A committed Badger "+
			"transaction that can read needs conflict detection, which the node store turns off: route the write "+
			"through storage.KV.NewBatch, or reverse the decision with a new record (%s)", site, detectConflictsRecord)
	}
}

// badgerFile is one parsed non-test file of the module, with the name it imports Badger's root
// package under, or "" when it does not import it.
type badgerFile struct {
	rel    string
	fset   *token.FileSet
	syntax *ast.File
	alias  string
}

// moduleGoFiles parses every non-test .go file of the module, outside third_party/ and the bench
// directory, grouped by directory, noting which import Badger's root package. Only such a file can
// name a Badger transaction type, but any file can call one of badgerOpensAnywhere.
func moduleGoFiles(moduleRoot string) (map[string][]badgerFile, error) {
	packages := map[string][]badgerFile{}
	err := filepath.WalkDir(moduleRoot, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(moduleRoot, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if entry.IsDir() {
			if rel == "third_party" || rel == "bench" || rel != "." && strings.HasPrefix(entry.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
			return nil
		}
		fset := token.NewFileSet()
		syntax, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		alias := ""
		for _, spec := range syntax.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil || importPath != "github.com/dgraph-io/badger/v4" {
				continue
			}
			alias = "badger"
			if spec.Name != nil {
				alias = spec.Name.Name
			}
		}
		packages[filepath.Dir(rel)] = append(packages[filepath.Dir(rel)], badgerFile{rel: rel, fset: fset, syntax: syntax, alias: alias})
		return nil
	})
	return packages, err
}

// badgerUpdateSites lists every call outside the allowed sites that makes or commits a Badger
// update transaction, as "position Func calls Name".
func badgerUpdateSites(packages map[string][]badgerFile) []string {
	var sites []string
	for _, files := range packages {
		txnNames := badgerTxnNames(files)
		for _, file := range files {
			sites = append(sites, badgerUpdateSitesIn(file, txnNames)...)
		}
	}
	slices.Sort(sites)
	return sites
}

// badgerTxnNames collects, over one package's Badger-importing files, every name declared with a
// Badger transaction or batch type (a field, a variable, a parameter, a closure's parameter) or
// assigned the result of a call that makes one. A name shared with another type only adds a
// false alarm, which fails loudly.
func badgerTxnNames(files []badgerFile) map[string]bool {
	names := map[string]bool{}
	for _, file := range files {
		if file.alias == "" {
			continue
		}
		ast.Inspect(file.syntax, func(node ast.Node) bool {
			switch decl := node.(type) {
			case *ast.Field:
				if isBadgerTxnType(decl.Type, file.alias) {
					for _, name := range decl.Names {
						names[name.Name] = true
					}
				}
			case *ast.ValueSpec:
				if decl.Type != nil && isBadgerTxnType(decl.Type, file.alias) {
					for _, name := range decl.Names {
						names[name.Name] = true
					}
				}
			case *ast.AssignStmt:
				for i, rhs := range decl.Rhs {
					call, ok := rhs.(*ast.CallExpr)
					if !ok || i >= len(decl.Lhs) {
						continue
					}
					if selector, ok := call.Fun.(*ast.SelectorExpr); ok && badgerOpenCalls[selector.Sel.Name] {
						if name := lastName(decl.Lhs[i]); name != "" {
							names[name] = true
						}
					}
				}
			}
			return true
		})
	}
	return names
}

// isBadgerTxnType reports whether expr is badger.Txn, badger.WriteBatch or a pointer to either.
func isBadgerTxnType(expr ast.Expr, alias string) bool {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	selector, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := selector.X.(*ast.Ident)
	return ok && pkg.Name == alias && badgerTxnTypes[selector.Sel.Name]
}

// lastName is the identifier an expression ends in: x for x, txn for b.txn, "" otherwise.
func lastName(expr ast.Expr) string {
	switch named := expr.(type) {
	case *ast.Ident:
		return named.Name
	case *ast.SelectorExpr:
		return named.Sel.Name
	}
	return ""
}

// badgerUpdateSitesIn lists one file's Badger update calls outside the allowed sites, and, inside
// the two transaction-holding types, the call each must never make.
func badgerUpdateSitesIn(file badgerFile, txnNames map[string]bool) []string {
	var sites []string
	for _, decl := range file.syntax.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		receiver := receiverName(fn)
		site := file.rel + ":" + fn.Name.Name
		if receiver != "" {
			site = file.rel + ":" + receiver + "." + fn.Name.Name
		}
		holder := file.rel + ":" + receiver
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			selector, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if why := badgerCallFinding(file, site, holder, selector, call, txnNames); why != "" {
				sites = append(sites, file.fset.Position(call.Pos()).String()+" "+site+" "+why)
			}
			return true
		})
	}
	return sites
}

// badgerCallFinding is why one call breaks the guard, or "".
func badgerCallFinding(file badgerFile, site, holder string, selector *ast.SelectorExpr, call *ast.CallExpr, txnNames map[string]bool) string {
	name := selector.Sel.Name
	onTxn := txnNames[lastName(selector.X)]
	switch {
	case holder == batchReceiver:
		if badgerReadCalls[name] && onTxn {
			return "reads through the batch's transaction with " + name
		}
		return ""
	case holder == overlayReceiver:
		if badgerCommitCalls[name] && onTxn {
			return "commits the overlay's transaction with " + name
		}
		return ""
	case allowedBadgerUpdateSites[site]:
		return ""
	}
	opens := badgerOpensAnywhere
	if file.alias != "" {
		opens = badgerOpenCalls
	}
	if opens[name] && isUpdateTransaction(name, call) || badgerCommitCalls[name] && onTxn {
		return "calls " + name
	}
	return ""
}

// isUpdateTransaction reports whether a matched call makes an update transaction: NewTransaction
// and NewTransactionAt only when their update argument is not the literal false.
func isUpdateTransaction(name string, call *ast.CallExpr) bool {
	var update ast.Expr
	switch name {
	case "NewTransaction":
		if len(call.Args) == 1 {
			update = call.Args[0]
		}
	case "NewTransactionAt":
		if len(call.Args) == 2 {
			update = call.Args[1]
		}
	default:
		return true
	}
	ident, ok := update.(*ast.Ident)
	return !ok || ident.Name != "false"
}

// receiverName is the base type name of fn's receiver, "" for a plain function.
func receiverName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return ""
	}
	expr := fn.Recv.List[0].Type
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	if ident, ok := expr.(*ast.Ident); ok {
		return ident.Name
	}
	return ""
}

// TestHeldSnapshotHeapPerCommitIsTheWatermarkOnly is the decision record's third guard: with one
// snapshot held, a committed batch leaves only Badger's read watermark entry (about 32 B) in the
// heap, not the conflict keys of the transaction (about 243 B with detection on).
func TestHeldSnapshotHeapPerCommitIsTheWatermarkOnly(t *testing.T) {
	if testing.Short() {
		t.Skip("commits 200,000 batches")
	}
	kv, err := OpenBadgerKV(t.TempDir(), BadgerTuning{MemTableMB: 64}, nil)
	if err != nil {
		t.Fatalf("OpenBadgerKV: %v", err)
	}
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing the store: %v", err)
		}
	})
	held := kv.NewSnapshot()
	defer held.Discard()

	const commits = 200_000
	heapBefore := settledHeapAlloc()
	key := make([]byte, 16)
	value := []byte("v")
	for i := range commits {
		batch := kv.NewBatch()
		binary.BigEndian.PutUint64(key, uint64(i))
		binary.BigEndian.PutUint64(key[8:], 0)
		if err := batch.Set(key, value); err != nil {
			t.Fatalf("batch %d: Set: %v", i, err)
		}
		binary.BigEndian.PutUint64(key[8:], 1)
		if err := batch.Set(key, value); err != nil {
			t.Fatalf("batch %d: Set: %v", i, err)
		}
		if err := batch.Commit(false); err != nil {
			t.Fatalf("batch %d: Commit: %v", i, err)
		}
	}
	heapAfter := settledHeapAlloc()
	growth := int64(heapAfter) - int64(heapBefore)
	perCommit := float64(growth) / commits
	t.Logf("heap growth %d B over %d commits with a snapshot held: %.1f B per commit", growth, commits, perCommit)
	if perCommit >= 100 {
		t.Fatalf("with a snapshot held each committed batch keeps %.1f B of heap, want under 100 (about 32 B, Badger's "+
			"read watermark); about 243 B means conflict detection is back on (%s)", perCommit, detectConflictsRecord)
	}
	runtime.KeepAlive(held)
}

// settledHeapAlloc is HeapAlloc after two forced collections.
func settledHeapAlloc() uint64 {
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}
