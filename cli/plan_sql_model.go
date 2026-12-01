package cli

import (
	"bufio"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
)

// sqlModelRequest is what the model builder needs besides the schema.
type sqlModelRequest struct {
	schema     *sqlSchema
	counts     map[string]int64
	maxBuckets int
}

// sqlKindBuild is one kind being built: the tables it reads and the facts
// the reference pass needs about its key.
type sqlKindBuild struct {
	name    string
	tables  []*sqlTable
	kind    ModelKind
	keyName string
	// fieldOf maps a column name, lower-cased, to the field it became.
	fieldOf map[string]string
	// unsigned lists the bigint unsigned columns, which can exceed an int.
	unsigned []string
}

// sqlSchemaModel builds the plan model of a schema (spec section 4). Facts a
// schema cannot give (presence, sizes, counts) are left at their honest
// values, and every judgement the reader made is written to Notes.
func sqlSchemaModel(req sqlModelRequest) (*PlanModel, error) {
	schema := req.schema
	builds := sqlGroupTables(schema)
	if len(builds) > req.maxBuckets {
		return nil, fmt.Errorf("plan: %d tables is more than --max-buckets %d. Raise --max-buckets, or dump fewer tables with 'mysqldump --no-data <db> <table>...' or 'pg_dump --schema-only -t <table>'",
			len(builds), req.maxBuckets)
	}
	model := &PlanModel{Version: PlanModelVersion, Source: "sql", Dialect: string(schema.dialect)}
	var notes []string
	for _, build := range builds {
		notes = append(notes, sqlBuildKind(build, schema, req.counts)...)
	}
	var unsigned []string
	for _, build := range builds {
		unsigned = append(unsigned, build.unsigned...)
	}
	if len(unsigned) > 0 {
		notes = append(notes, "bigint unsigned columns can hold a value above 9223372036854775807, which does not fit the int type, and ingest refuses that row: "+sqlCapList(unsigned, 30))
	}
	byTable := map[string]*sqlKindBuild{}
	for _, build := range builds {
		for _, table := range build.tables {
			byTable[strings.ToLower(table.name)] = build
		}
	}
	notes = append(notes, sqlResolveReferences(builds, byTable)...)
	for _, build := range builds {
		model.Kinds = append(model.Kinds, build.kind)
	}
	var linkNotes []string
	model.Links, linkNotes = sqlLinkTables(builds)
	notes = append(notes, linkNotes...)
	notes = append(notes, sqlUnusedCounts(req.counts, byTable)...)
	notes = append(notes, schema.notes...)
	model.Notes = append(notes, sqlSchemaFacts(schema)...)
	return model, nil
}

// sqlGroupTables puts same-shaped numbered tables into one kind, the way
// planGroupFiles does for numbered files, and sorts kinds by name.
func sqlGroupTables(schema *sqlSchema) []*sqlKindBuild {
	var builds []*sqlKindBuild
	position := map[string]int{}
	for index, table := range schema.tables {
		if len(table.columns) == 0 {
			continue
		}
		key := fmt.Sprintf("table:%d", index)
		if stem := planFamilyStem(table.name); stem != "" {
			key = "family:" + strings.ToLower(stem) + "\x00" + sqlSignature(table)
		}
		at, seen := position[key]
		if !seen {
			at = len(builds)
			position[key] = at
			builds = append(builds, &sqlKindBuild{name: table.name})
		}
		builds[at].tables = append(builds[at].tables, table)
	}
	taken := map[string]bool{}
	for _, build := range builds {
		if len(build.tables) == 1 {
			taken[strings.ToLower(build.name)] = true
		}
	}
	for _, build := range builds {
		stem := planFamilyStem(build.tables[0].name)
		if len(build.tables) > 1 && !taken[strings.ToLower(stem)] {
			build.name = stem
			taken[strings.ToLower(stem)] = true
		}
	}
	// A family whose stem is another table's name cannot be one kind.
	var expanded []*sqlKindBuild
	for _, build := range builds {
		if len(build.tables) > 1 && build.name == build.tables[0].name {
			for _, table := range build.tables {
				expanded = append(expanded, &sqlKindBuild{name: table.name, tables: []*sqlTable{table}})
			}
			continue
		}
		expanded = append(expanded, build)
	}
	slices.SortFunc(expanded, func(a, b *sqlKindBuild) int { return strings.Compare(a.name, b.name) })
	return expanded
}

// sqlSignature is the column names and types of a table, which tell whether
// two numbered tables have one shape.
func sqlSignature(table *sqlTable) string {
	parts := make([]string, len(table.columns))
	for index, column := range table.columns {
		parts[index] = strings.ToLower(column.name) + ":" + column.base
		if column.array {
			parts[index] += "[]"
		}
	}
	return strings.Join(parts, ",")
}

// sqlBuildKind makes the kind of one group from its first table and returns
// the notes about it. The other tables of a family have the same shape.
func sqlBuildKind(build *sqlKindBuild, schema *sqlSchema, counts map[string]int64) []string {
	table := build.tables[0]
	var notes []string
	if len(build.tables) > 1 {
		names := make([]string, len(build.tables))
		for index, member := range build.tables {
			names[index] = member.name
		}
		notes = append(notes, fmt.Sprintf("%d tables of one shape (%s) are read as one kind %s",
			len(build.tables), strings.Join(names, ", "), build.name))
	}
	key, keyNotes := sqlPrimaryColumn(table)
	notes = append(notes, keyNotes...)
	unique := sqlUniqueColumns(table)
	build.fieldOf = map[string]string{}
	build.kind = ModelKind{Name: build.name}
	for _, member := range build.tables {
		qualified := member.name
		if member.schema != "" && schema.dialect == sqlPostgres {
			qualified = member.schema + "." + member.name
		}
		build.kind.Tables = append(build.kind.Tables, qualified)
	}
	if len(table.primaryKey) > 1 {
		build.kind.KeyColumns = table.primaryKey
	}
	var large []string
	for _, column := range table.columns {
		field := ModelField{Name: column.name, PresentPermille: 1000}
		word, known := sqlTypeWord(column, schema.dialect, schema.userTypes)
		field.Type = word
		if !known {
			notes = append(notes, fmt.Sprintf("%s.%s has type %s, which the reader has no word for: read as any", table.name, column.name, column.base))
		}
		if column.unsigned && column.base == "bigint" {
			build.unsigned = append(build.unsigned, table.name+"."+column.name)
		}
		if slices.Contains(sqlLargeBytes, column.base) {
			large = append(large, column.name)
		}
		if key != "" && strings.EqualFold(column.name, key) {
			field.Name = "_id"
			field.Column = column.name
			build.keyName = "_id"
			field.DistinctPermille = 1000
		} else if unique[strings.ToLower(column.name)] {
			field.DistinctPermille = 1000
		}
		build.fieldOf[strings.ToLower(column.name)] = field.Name
		build.kind.Fields = append(build.kind.Fields, field)
	}
	if large != nil {
		notes = append(notes, fmt.Sprintf("%s.%s may hold large bytes; a schema does not say how large", table.name, strings.Join(large, ", ")))
	}
	if build.keyName != "" || len(build.kind.KeyColumns) > 0 {
		// The export writes this file and the plan's load line ingests it.
		build.kind.Files = []string{planSafeName(build.name) + ".jsonl"}
	}
	slices.SortStableFunc(build.kind.Fields, func(a, b ModelField) int {
		return sqlIDFirst(a.Name) - sqlIDFirst(b.Name)
	})
	build.kind.Indexes = sqlModelIndexes(table, build.fieldOf)
	for _, member := range build.tables {
		if rows, ok := counts[strings.ToLower(member.name)]; ok {
			build.kind.Documents += rows
		}
	}
	return notes
}

func sqlIDFirst(name string) int {
	if name == "_id" {
		return 0
	}
	return 1
}

// sqlPrimaryColumn picks the column that becomes _id: a single-column primary
// key, else the one UNIQUE NOT NULL column. Otherwise it says why there is none.
func sqlPrimaryColumn(table *sqlTable) (string, []string) {
	switch len(table.primaryKey) {
	case 1:
		return table.primaryKey[0], nil
	case 0:
	default:
		return "", []string{fmt.Sprintf("%s has the composite key (%s): the bucket needs one text key; join them in the export",
			table.name, strings.Join(table.primaryKey, ", "))}
	}
	var candidates []string
	unique := sqlUniqueColumns(table)
	for _, column := range table.columns {
		if column.notNull && unique[strings.ToLower(column.name)] {
			candidates = append(candidates, column.name)
		}
	}
	if len(candidates) == 1 {
		return candidates[0], []string{fmt.Sprintf("%s has no primary key; %s is unique and not null, so it is read as _id", table.name, candidates[0])}
	}
	return "", []string{fmt.Sprintf("%s has no key at all: no _id, so the plan cannot name a key for its bucket", table.name)}
}

// sqlUniqueColumns is the set of columns, lower-cased, that are unique alone.
func sqlUniqueColumns(table *sqlTable) map[string]bool {
	unique := map[string]bool{}
	for _, column := range table.columns {
		if column.unique {
			unique[strings.ToLower(column.name)] = true
		}
	}
	for _, index := range table.indexes {
		if index.unique && len(index.columns) == 1 {
			unique[strings.ToLower(index.columns[0])] = true
		}
	}
	return unique
}

// sqlModelIndexes lists the secondary indexes by field name, dropping one
// that names a column the table lacks and one that repeats an earlier index.
func sqlModelIndexes(table *sqlTable, fieldOf map[string]string) [][]string {
	var indexes [][]string
	for _, index := range table.indexes {
		fields := make([]string, 0, len(index.columns))
		for _, column := range index.columns {
			field, ok := fieldOf[strings.ToLower(column)]
			if !ok {
				break
			}
			fields = append(fields, field)
		}
		if len(fields) != len(index.columns) || slices.Equal(fields, []string{"_id"}) {
			continue
		}
		if !slices.ContainsFunc(indexes, func(seen []string) bool { return slices.Equal(seen, fields) }) {
			indexes = append(indexes, fields)
		}
	}
	return indexes
}

// sqlResolveReferences gives every field that refers to another kind its Ref:
// declared foreign keys first, then references inferred from the column name.
func sqlResolveReferences(builds []*sqlKindBuild, byTable map[string]*sqlKindBuild) []string {
	var notes, inferred, unresolved, polymorphic []string
	declared := 0
	nameIndex := sqlNameIndex(builds)
	for _, build := range builds {
		table := build.tables[0]
		fieldOf := build.fieldOf
		hasRef := map[string]bool{}
		for _, key := range table.foreign {
			target, ok := byTable[strings.ToLower(key.table)]
			switch {
			case len(key.columns) != 1:
				notes = append(notes, fmt.Sprintf("%s has the composite foreign key (%s) to %s: not read as a reference",
					table.name, strings.Join(key.columns, ", "), key.table))
			case !ok:
				notes = append(notes, fmt.Sprintf("%s.%s refers to %s, which the dump does not create as a table: not read as a reference",
					table.name, key.columns[0], key.table))
			default:
				field := fieldOf[strings.ToLower(key.columns[0])]
				if field == "" || !sqlSetRef(build, field, target.name, "declared") {
					continue
				}
				hasRef[field] = true
				declared++
				if target == build {
					notes = append(notes, fmt.Sprintf("%s.%s refers to its own table: a tree", table.name, field))
				}
			}
		}
		for _, column := range table.columns {
			field := fieldOf[strings.ToLower(column.name)]
			stem, ok := sqlRefStem(column.name)
			if !ok || field == "_id" || hasRef[field] {
				continue
			}
			target, found := nameIndex[sqlNormalizeName(stem)]
			if !found || target.keyName == "" || !planIsKeyType(sqlFieldType(build, field)) {
				if sqlHasTypeColumn(table, stem) {
					polymorphic = append(polymorphic, table.name+"."+column.name)
				} else {
					unresolved = append(unresolved, table.name+"."+column.name)
				}
				continue
			}
			if sqlSetRef(build, field, target.name, "name") {
				inferred = append(inferred, fmt.Sprintf("%s.%s -> %s", table.name, column.name, target.name))
			}
		}
	}
	if declared > 0 {
		noun := "references are"
		if declared == 1 {
			noun = "reference is"
		}
		notes = append(notes, fmt.Sprintf("%d %s declared by a foreign key", declared, noun))
	}
	if len(inferred) > 0 {
		notes = append(notes, "references inferred from the column name, with no declared key: "+sqlCapList(inferred, 60))
	}
	if len(polymorphic) > 0 {
		notes = append(notes, "polymorphic references (an id column with a matching type column, such as commentable_type and commentable_id) can point at any table, so no reference is read: "+sqlCapList(polymorphic, 40))
	}
	if len(unresolved) > 0 {
		notes = append(notes, "columns named like a reference that name no table, so no reference is read: "+sqlCapList(unresolved, 40))
	}
	return notes
}

// sqlCapList joins at most limit items and says how many it left out.
func sqlCapList(items []string, limit int) string {
	if len(items) <= limit {
		return strings.Join(items, ", ")
	}
	return fmt.Sprintf("%s, and %d more", strings.Join(items[:limit], ", "), len(items)-limit)
}

func sqlFieldType(build *sqlKindBuild, field string) string {
	for _, candidate := range build.kind.Fields {
		if candidate.Name == field {
			return candidate.Type
		}
	}
	return ""
}

// sqlSetRef writes a reference on a field and reports whether it did.
func sqlSetRef(build *sqlKindBuild, field, target, evidence string) bool {
	for index := range build.kind.Fields {
		if build.kind.Fields[index].Name == field {
			build.kind.Fields[index].Ref = &ModelRef{To: target, ResolvePermille: 1000, Evidence: evidence}
			return true
		}
	}
	return false
}

// sqlNameIndex maps the singular, separator-free name of every kind that has
// a one-column key to the kind, so users_id, userId and id_user find users.
func sqlNameIndex(builds []*sqlKindBuild) map[string]*sqlKindBuild {
	index := map[string]*sqlKindBuild{}
	for _, build := range builds {
		if build.keyName == "" {
			continue
		}
		name := sqlNormalizeName(build.name)
		if _, taken := index[name]; !taken {
			index[name] = build
		}
	}
	return index
}

// sqlNormalizeName lower-cases a name, drops separators and singularises it.
func sqlNormalizeName(name string) string {
	name = strings.ToLower(strings.NewReplacer("_", "", "-", "", ".", "").Replace(name))
	switch {
	case strings.HasSuffix(name, "ies") && len(name) > 3:
		return name[:len(name)-3] + "y"
	case strings.HasSuffix(name, "sses"), strings.HasSuffix(name, "xes"), strings.HasSuffix(name, "ches"), strings.HasSuffix(name, "shes"):
		return name[:len(name)-2]
	case strings.HasSuffix(name, "s") && !strings.HasSuffix(name, "ss") && len(name) > 1:
		return name[:len(name)-1]
	}
	return name
}

// sqlRefStem finds the table name inside a reference-like column name:
// x_id, xId, xID and id_x give x.
func sqlRefStem(column string) (string, bool) {
	lower := strings.ToLower(column)
	switch {
	case strings.HasSuffix(lower, "_id") && len(column) > 3:
		return column[:len(column)-3], true
	case strings.HasPrefix(lower, "id_") && len(column) > 3:
		return column[3:], true
	case len(column) > 2 && (strings.HasSuffix(column, "Id") || strings.HasSuffix(column, "ID")):
		before := column[len(column)-3]
		if before >= 'a' && before <= 'z' {
			return column[:len(column)-2], true
		}
	}
	return "", false
}

// sqlLinkTables finds the tables that exist only to connect two kinds: keyed
// by exactly two references, with at most two other columns.
func sqlLinkTables(builds []*sqlKindBuild) ([]ModelLink, []string) {
	var links []ModelLink
	var notes []string
	for _, build := range builds {
		table := build.tables[0]
		keyColumns := table.primaryKey
		if len(keyColumns) != 2 {
			keyColumns = nil
			for _, index := range table.indexes {
				if index.unique && len(index.columns) == 2 {
					keyColumns = index.columns
					break
				}
			}
		}
		if len(keyColumns) != 2 {
			continue
		}
		var targets []string
		for _, column := range keyColumns {
			field := build.fieldOf[strings.ToLower(column)]
			ref := sqlFieldRef(build, field)
			if ref == nil {
				break
			}
			targets = append(targets, ref.To)
		}
		if len(targets) != 2 || len(table.columns)-2-sqlSurrogateKey(table) > 2 {
			continue
		}
		links = append(links, ModelLink{Kind: build.name, A: targets[0], B: targets[1]})
		notes = append(notes, fmt.Sprintf("%s is a link table of %s and %s", build.name, targets[0], targets[1]))
	}
	return links, notes
}

// sqlSurrogateKey is 1 when the table has a one-column primary key besides
// the two reference columns of its unique key, else 0.
func sqlSurrogateKey(table *sqlTable) int {
	if len(table.primaryKey) == 1 {
		return 1
	}
	return 0
}

func sqlFieldRef(build *sqlKindBuild, field string) *ModelRef {
	for _, candidate := range build.kind.Fields {
		if candidate.Name == field {
			return candidate.Ref
		}
	}
	return nil
}

// sqlUnusedCounts notes the --counts lines that name no table of the schema.
func sqlUnusedCounts(counts map[string]int64, byTable map[string]*sqlKindBuild) []string {
	var unknown []string
	for _, name := range sortedKeys(counts) {
		if _, ok := byTable[name]; !ok {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	return []string{"--counts names tables the schema does not have, which are ignored: " + sqlCapList(unknown, 20)}
}

// sqlSchemaFacts are the notes about the dump as a whole.
func sqlSchemaFacts(schema *sqlSchema) []string {
	var notes []string
	if len(schema.views) > 0 {
		names := make([]string, len(schema.views))
		for index, view := range schema.views {
			names[index] = view.name
		}
		noun := "views are"
		if len(names) == 1 {
			noun = "view is"
		}
		notes = append(notes, fmt.Sprintf("%d %s read but not planned as kinds: %s", len(names), noun, sqlCapList(names, 20)))
	}
	if len(schema.skipped) > 0 {
		var parts []string
		for _, label := range sortedKeys(schema.skipped) {
			parts = append(parts, fmt.Sprintf("%s x%d", label, schema.skipped[label]))
		}
		notes = append(notes, "statements not read: "+strings.Join(parts, ", "))
	}
	if schema.dataBytes > 0 {
		notes = append(notes, fmt.Sprintf("data in the dump was skipped unread: %s bytes", planCount(schema.dataBytes)))
	}
	return notes
}

// parseSQLCounts reads the --counts file: one "table<TAB>rows" per line.
// Table names are kept lower-cased. A NULL row count, which MySQL gives a
// view, is skipped.
func parseSQLCounts(source io.Reader) (map[string]int64, error) {
	counts := map[string]int64{}
	scanner := bufio.NewScanner(source)
	for number := 1; scanner.Scan(); number++ {
		line := strings.TrimRight(scanner.Text(), "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		name, rows, ok := strings.Cut(line, "\t")
		count, err := strconv.ParseInt(strings.TrimSpace(rows), 10, 64)
		if rows == "NULL" && ok && name != "" {
			continue
		}
		if !ok || name == "" || err != nil || count < 0 {
			return nil, refuse(fmt.Sprintf("counts line %d: expected \"<table><TAB><rows>\"", number),
				"Make the file with the command for your database in 'hoarddb plan --help'")
		}
		counts[strings.ToLower(name)] = count
		if dot := strings.LastIndex(name, "."); dot >= 0 {
			counts[strings.ToLower(name[dot+1:])] = count
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read the counts file: %w", err)
	}
	return counts, nil
}

// sqlHasTypeColumn reports a sibling column that says what a reference column
// points at: x_type, or xType, beside x_id.
func sqlHasTypeColumn(table *sqlTable, stem string) bool {
	for _, column := range table.columns {
		if strings.EqualFold(column.name, stem+"_type") || strings.EqualFold(column.name, stem+"type") {
			return true
		}
	}
	return false
}
