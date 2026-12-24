package wire

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	hraft "github.com/hashicorp/raft"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

const internodeGolden = "testdata/internode-vocabulary.txt"

// simpleConst is one integer constant a source scan found, with the value its expression
// evaluates to. The scan reads the source text only, so a constant whose type is declared in
// another file of the package, or whose value names a constant of an imported package, still
// resolves.
type simpleConst struct {
	name  string
	value uint64
}

// evalSimpleInt evaluates the integer constant expressions the golden scans encounter: literals,
// local or imported constants, parentheses and the bitwise/add/shift operators.
func evalSimpleInt(expr ast.Expr, iota int, locals, known map[string]uint64) (uint64, bool) {
	switch e := expr.(type) {
	case *ast.BasicLit:
		if e.Kind != token.INT {
			return 0, false
		}
		value, err := strconv.ParseUint(strings.ReplaceAll(e.Value, "_", ""), 0, 64)
		return value, err == nil
	case *ast.Ident:
		if e.Name == "iota" {
			return uint64(iota), true
		}
		value, ok := locals[e.Name]
		if !ok {
			value, ok = known[e.Name]
		}
		return value, ok
	case *ast.ParenExpr:
		return evalSimpleInt(e.X, iota, locals, known)
	case *ast.SelectorExpr:
		pkg, ok := e.X.(*ast.Ident)
		if !ok {
			return 0, false
		}
		if value, ok := known[pkg.Name+"."+e.Sel.Name]; ok {
			return value, true
		}
		value, ok := known[e.Sel.Name]
		return value, ok
	case *ast.BinaryExpr:
		left, ok := evalSimpleInt(e.X, iota, locals, known)
		if !ok {
			return 0, false
		}
		right, ok := evalSimpleInt(e.Y, iota, locals, known)
		if !ok {
			return 0, false
		}
		switch e.Op {
		case token.OR:
			return left | right, true
		case token.ADD:
			return left + right, true
		case token.SHL:
			return left << right, true
		}
	}
	return 0, false
}

// simpleIntConsts reads the integer const declarations of one Go source file. known maps
// imported package selector names ("transport.KindProbe") or bare names to values.
func simpleIntConsts(t *testing.T, path string, match func(string) bool, known map[string]uint64) []simpleConst {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	locals := map[string]uint64{}
	var found []simpleConst
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for iota, spec := range gen.Specs {
			valueSpec, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range valueSpec.Names {
				if i >= len(valueSpec.Values) {
					continue
				}
				value, ok := evalSimpleInt(valueSpec.Values[i], iota, locals, known)
				if !ok {
					continue
				}
				locals[name.Name] = value
				if match(name.Name) {
					found = append(found, simpleConst{name: name.Name, value: value})
				}
			}
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].name < found[j].name })
	return found
}

func formatSimpleConsts(constants []simpleConst) []string {
	lines := make([]string, 0, len(constants))
	for _, constant := range constants {
		lines = append(lines, fmt.Sprintf("%s 0x%02x", constant.name, constant.value))
	}
	return lines
}

// raftModuleVersion reads the github.com/hashicorp/raft version from go.mod, so moving the
// library changes the golden even when the module proxy cache is not present.
func raftModuleVersion(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../go.mod")
	if err != nil {
		t.Fatalf("reading go.mod: %v", err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "github.com/hashicorp/raft" {
			return fields[1]
		}
	}
	t.Fatal("go.mod names no github.com/hashicorp/raft module")
	return ""
}

// ringClassFiles lists the wire files that declare RingClass constants. The golden records every
// RingClass* constant in them, read from the source, so a new admin or read class changes it.
func ringClassFiles(t *testing.T) []string {
	t.Helper()
	pattern := regexp.MustCompile(`(?m)^\s*RingClass[A-Za-z0-9_]*(?:\s+[A-Za-z_][A-Za-z0-9_]*)?\s*=`)
	paths, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("listing cluster/wire: %v", err)
	}
	var files []string
	for _, entry := range paths {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("reading %s: %v", name, err)
		}
		if pattern.Match(raw) {
			files = append(files, name)
		}
	}
	sort.Strings(files)
	if len(files) == 0 {
		t.Fatal("no cluster/wire source file declares a RingClass constant: the ring class scan is broken")
	}
	return files
}

// internodeVocabularyLines is the internode vocabulary golden: the message kinds of all six
// defining files, the closed kind registry, the control kinds, EnvelopeVersion, the record classes
// and opFlagsKnown, the FieldOp numbers and forward-read sub-kinds, the dedupe and seed record
// formats, cursorVersion, the ring classes and the hashicorp/raft module version and
// ProtocolVersion.
func internodeVocabularyLines(t *testing.T) []string {
	t.Helper()
	lines := []string{fmt.Sprintf("level %d", cluster.StateLevel)}
	kindFiles := []struct {
		label, path string
	}{
		{"transport.kinds", "../../transport/kinds.go"},
		{"transport.relay", "../../transport/relay.go"},
		{"transport.seedcodec", "../../transport/seedcodec.go"},
		{"transport.control", "../../transport/control.go"},
		{"wire.slotscancodec", "slotscancodec.go"},
		{"wire.handoff", "handoff.go"},
	}
	knownTransport := map[string]uint64{}
	for _, file := range kindFiles[:4] {
		for _, constant := range simpleIntConsts(t, file.path, func(string) bool { return true }, nil) {
			knownTransport[constant.name] = constant.value
			knownTransport["transport."+constant.name] = constant.value
		}
	}
	for _, file := range kindFiles {
		constants := formatSimpleConsts(simpleIntConsts(t, file.path, func(name string) bool {
			return strings.HasPrefix(name, "Kind") || strings.HasPrefix(name, "kind")
		}, knownTransport))
		if len(constants) == 0 {
			t.Fatalf("%s declares no kind constant: the message kind scan is broken", file.path)
		}
		for _, line := range constants {
			lines = append(lines, "message_kind "+file.label+" "+line)
		}
	}
	for kind := 0; kind <= 0xFF; kind++ {
		if channel, ok := transport.KindChannel(byte(kind)); ok {
			lines = append(lines, fmt.Sprintf("kind_channel 0x%02x %s", kind, channel))
			if channel == transport.ChannelControl {
				lines = append(lines, fmt.Sprintf("control_kind 0x%02x", kind))
			}
		}
	}
	lines = append(lines, fmt.Sprintf("envelope_version 0x%02x", transport.EnvelopeVersion))
	for _, line := range constLines(t, "../opcodec.go", func(name string) bool { return strings.HasPrefix(name, "Op") }) {
		lines = append(lines, "record_class "+line)
	}
	for _, line := range constLines(t, "../opcodec.go", func(name string) bool { return name == "opFlagsKnown" }) {
		lines = append(lines, "op_flags_known_const "+line)
	}
	lines = append(lines, fmt.Sprintf("op_flags_known 0x%02x", cluster.KnownOpFlags()))
	for _, line := range constLines(t, "fieldforward.go", func(name string) bool { return strings.HasPrefix(name, "FieldOp") }) {
		lines = append(lines, "field_op "+line)
	}
	for _, line := range constLines(t, "peercodec.go", func(name string) bool { return strings.HasPrefix(name, "forwardRead") }) {
		lines = append(lines, "forward_read_sub "+line)
	}
	for _, line := range constLines(t, "dedupe_wire.go", func(name string) bool { return name == "dedupeEntryFormat" }) {
		lines = append(lines, "dedupe_format "+line)
	}
	for _, line := range constLines(t, "seedrecord.go", func(name string) bool {
		return name == "seedRecordVersion" || name == "seedRecordFlagRetiredIntact"
	}) {
		lines = append(lines, "seed_record "+line)
	}
	for _, line := range constLines(t, "../cursor.go", func(name string) bool { return name == "cursorVersion" }) {
		lines = append(lines, "cursor_version "+line)
	}
	for _, file := range ringClassFiles(t) {
		constants := formatSimpleConsts(simpleIntConsts(t, file, func(name string) bool { return strings.HasPrefix(name, "RingClass") }, nil))
		if len(constants) == 0 {
			t.Fatalf("%s declares no RingClass constant: the ring class scan is broken", file)
		}
		for _, line := range constants {
			lines = append(lines, "ring_class "+file+" "+line)
		}
	}
	classes := RingClasses()
	sorted := make([]int, len(classes))
	for i, class := range classes {
		sorted[i] = int(class)
	}
	sort.Ints(sorted)
	var formatted []string
	for _, class := range sorted {
		formatted = append(formatted, fmt.Sprintf("0x%02x", class))
	}
	lines = append(lines, "ring_classes "+strings.Join(formatted, " "))
	lines = append(lines, "raft_module_version "+raftModuleVersion(t))
	lines = append(lines, fmt.Sprintf("raft_protocol_version %d", hraft.DefaultConfig().ProtocolVersion))
	return lines
}

// TestInternodeVocabularyGolden: the internode golden records the shared node-to-node surfaces and
// the library version. Adding a message kind in any of the six defining files, a control kind, a
// ring class, a forward-read sub-kind or a format number changes the generated text and fails this
// test until StateLevel moves and the golden is regenerated. Against: a kind added in one defining
// file without the golden changing.
func TestInternodeVocabularyGolden(t *testing.T) {
	text := strings.Join(internodeVocabularyLines(t), "\n") + "\n"
	if *updateOnDiskGolden {
		old, err := os.ReadFile(internodeGolden)
		if err != nil && !*createOnDiskGolden {
			t.Fatalf("%s does not exist (%v): -update does not create it unless -create is given", internodeGolden, err)
		}
		if err == nil && bytes.HasPrefix(old, []byte(fmt.Sprintf("level %d\n", cluster.StateLevel))) && !bytes.Equal(old, []byte(text)) {
			t.Fatalf("%s was recorded at level %d, the build still declares it, and the contents changed: bump cluster.StateLevel and add its row to cluster/stateversions.go first, then regenerate", internodeGolden, cluster.StateLevel)
		}
		if err := os.WriteFile(internodeGolden, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(internodeGolden)
	if err != nil {
		t.Fatalf("%s is missing (%v): regenerate it with 'go test ./cluster/wire -run TestInternodeVocabularyGolden -update -create'", internodeGolden, err)
	}
	if string(want) != text {
		t.Fatalf("the internode vocabulary changed: bump cluster.StateLevel, add its row to cluster/stateversions.go and regenerate %s with 'go test ./cluster/wire -run TestInternodeVocabularyGolden -update -create'", internodeGolden)
	}
}
