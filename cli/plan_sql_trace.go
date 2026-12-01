package cli

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// sqlTraceBuilder turns the shapes of a workload into the trace of a model.
type sqlTraceBuilder struct {
	model       *PlanModel
	index       *sqlSchemaIndex
	th          PlanThresholds
	kindOfTable map[string]string
	kindByName  map[string]*ModelKind
	// fieldByColumn maps kind, NUL and the lower-cased column to the field name.
	fieldByColumn map[string]string
	notes         []string
}

func newSQLTraceBuilder(model *PlanModel, index *sqlSchemaIndex, th PlanThresholds) *sqlTraceBuilder {
	builder := &sqlTraceBuilder{model: model, index: index, th: th, kindOfTable: map[string]string{},
		kindByName: map[string]*ModelKind{}, fieldByColumn: map[string]string{}}
	for position := range model.Kinds {
		kind := &model.Kinds[position]
		builder.kindByName[kind.Name] = kind
		for _, table := range kind.Tables {
			name := strings.ToLower(table)
			if dot := strings.LastIndex(name, "."); dot >= 0 {
				name = name[dot+1:]
			}
			builder.kindOfTable[name] = kind.Name
		}
		for _, field := range kind.Fields {
			column := field.Name
			if field.Column != "" {
				column = field.Column
			}
			builder.fieldByColumn[kind.Name+"\x00"+strings.ToLower(column)] = field.Name
		}
	}
	return builder
}

// sqlApplyWorkload makes the trace, the references the log proves and the
// notes of a SQL model from the workload of its query log (spec section 5).
func sqlApplyWorkload(model *PlanModel, index *sqlSchemaIndex, workload *sqlWorkload, th PlanThresholds) {
	builder := newSQLTraceBuilder(model, index, th)
	builder.referencesFromJoins(workload)
	remaining := map[int]int64{}
	for _, stat := range workload.shapes {
		if stat.understood {
			remaining[stat.id] = stat.count
		}
	}
	var units [][]TraceLine
	for _, group := range workload.transactions() {
		for _, stat := range group.shapes {
			remaining[stat.id] = max(remaining[stat.id]-group.count, 0)
			if unit := builder.unit(stat.shape, group.count); len(unit) > 0 {
				unit[0].AtomicWith = group.id
				units = append(units, unit[:1])
			}
		}
	}
	merged, consumed := builder.families(workload.shapes, remaining)
	units = append(units, merged...)
	for _, stat := range workload.shapes {
		if stat.understood && !consumed[stat.id] && remaining[stat.id] > 0 {
			if unit := builder.unit(stat.shape, remaining[stat.id]); len(unit) > 0 {
				units = append(units, unit)
			}
		}
	}
	slices.SortStableFunc(units, func(a, b []TraceLine) int { return strings.Compare(sqlUnitKey(a[0]), sqlUnitKey(b[0])) })
	model.Trace = nil
	for _, unit := range units {
		model.Trace = append(model.Trace, unit...)
	}
	for position := range model.Trace {
		model.Trace[position].Ordinal = position + 1
	}
	model.Log = sqlModelLog(workload)
	model.Notes = append(model.Notes, builder.notes...)
	model.Notes = append(model.Notes, sqlLogNotes(workload)...)
}

func sqlUnitKey(line TraceLine) string {
	return line.Statement + "\x00" + line.Coll + "\x00" + line.Op + "\x00" + line.AtomicWith
}

// sqlModelLog records what the log held.
func sqlModelLog(workload *sqlWorkload) *ModelLog {
	log := &ModelLog{Format: string(workload.format), Statements: workload.statements, Housekeeping: workload.housekeeping,
		OtherShapes: workload.otherShapes, First: workload.first, Last: workload.last, Sessions: workload.facts.sessions}
	if workload.otherShapes > 0 {
		log.ShapeCap = workload.shapeCap
	}
	for _, label := range sortedKeys(workload.notUnderstood) {
		log.NotUnderstood = append(log.NotUnderstood, ModelCount{Label: label, Executions: workload.notUnderstood[label]})
	}
	return log
}

// sqlLogNotes are the facts about the log that the plan prints under Inputs.
func sqlLogNotes(workload *sqlWorkload) []string {
	var notes []string
	var unknown int64
	for _, count := range workload.notUnderstood {
		unknown += count
	}
	notes = append(notes, fmt.Sprintf("query log (%s): %s statements read, %s not understood%s, %s housekeeping statements set aside",
		workload.format, planCount(workload.statements), planCount(unknown+workload.otherShapes), sqlShareText(unknown+workload.otherShapes, workload.statements),
		planCount(workload.housekeeping)))
	if workload.first != "" {
		notes = append(notes, fmt.Sprintf("capture window: %s to %s", workload.first, workload.last))
	}
	switch workload.format {
	case sqlLogSlow:
		if workload.facts.hasFastest && workload.facts.fastestSeconds > 0.1 {
			notes = append(notes, fmt.Sprintf("long_query_time is above 0; fast reads are missing: the fastest statement took %.3g s", workload.facts.fastestSeconds))
		}
	case sqlLogPostgres:
		if !workload.facts.sessions {
			notes = append(notes, "transactions not visible: set log_line_prefix = '%m [%p] '")
		}
	case sqlLogStatements, sqlLogDigest:
		notes = append(notes, "no sessions: rule 5 not decided")
	}
	if workload.truncated > 0 {
		notes = append(notes, sqlCutNote(workload))
	}
	if workload.otherShapes > 0 {
		notes = append(notes, fmt.Sprintf("%s executions are of shapes past the cap of %s distinct shapes, and are counted as other shapes",
			planCount(workload.otherShapes), planCount(int64(workload.shapeCap))))
	}
	if workload.evicted > 0 {
		notes = append(notes, fmt.Sprintf("%s connections were evicted past the cap of %s open sessions, %s of them with an open transaction, which is not counted",
			planCount(workload.evicted), planCount(int64(workload.sessionCap)), planCount(workload.evictedOpen)))
	}
	return notes
}

func sqlCutNote(workload *sqlWorkload) string {
	switch workload.format {
	case sqlLogStatements:
		return fmt.Sprintf("%s statements are cut at track_activity_query_size and are not understood: set track_activity_query_size = 16384", planCount(workload.truncated))
	case sqlLogDigest:
		return fmt.Sprintf("%s digests are cut at performance_schema_max_digest_length and are not understood: raise performance_schema_max_digest_length and restart", planCount(workload.truncated))
	}
	return fmt.Sprintf("%s statements end inside a quote or a parenthesis, because the log or the server cut them, and are not understood", planCount(workload.truncated))
}

// sqlShareText writes " (12.5 %)" for a share of a total, or nothing for no total.
func sqlShareText(part, total int64) string {
	if total <= 0 {
		return ""
	}
	return fmt.Sprintf(" (%.1f %%)", float64(part)*100/float64(total))
}

// fieldName is the model field a column became, or the column when the table is unknown.
func (b *sqlTraceBuilder) fieldName(table, column string) string {
	if field, ok := b.fieldByColumn[b.kindOfTable[table]+"\x00"+strings.ToLower(column)]; ok {
		return field
	}
	return column
}

func (b *sqlTraceBuilder) isKey(ref sqlColumnRef) bool {
	return b.fieldName(ref.table, ref.column) == "_id"
}

// pinned lists the fields of the main table that an equality or IN fixes.
func (b *sqlTraceBuilder) pinned(shape sqlShape) []string {
	var fields []string
	for _, pred := range shape.preds {
		if pred.ref.table != shape.main || pred.ref.column == "" || (pred.class != "eq" && pred.class != "in") {
			continue
		}
		if field := b.fieldName(pred.ref.table, pred.ref.column); !slices.Contains(fields, field) {
			fields = append(fields, field)
		}
	}
	return fields
}

// pinsKey reports a read that fixes the whole key of its table, or one unique column.
func (b *sqlTraceBuilder) pinsKey(shape sqlShape) bool {
	table, ok := b.index.tables[shape.main]
	if !ok {
		return false
	}
	pinned := b.pinned(shape)
	keyColumns := table.primaryKey
	if len(keyColumns) > 0 {
		all := true
		for _, column := range keyColumns {
			all = all && slices.Contains(pinned, b.fieldName(shape.main, column))
		}
		if all {
			return true
		}
	}
	kind := b.kindByName[b.kindOfTable[shape.main]]
	for _, field := range kind.Fields {
		if field.Name != "_id" && field.DistinctPermille == 1000 && slices.Contains(pinned, field.Name) {
			return true
		}
	}
	return slices.Contains(pinned, "_id")
}

// mainSorts lists the ORDER BY items that are columns of the main table.
func (b *sqlTraceBuilder) mainSorts(shape sqlShape, keys []sqlSortKey) []string {
	var sorts []string
	for _, key := range keys {
		if key.ref.table != shape.main || key.ref.column == "" {
			continue
		}
		direction := "asc"
		if key.desc {
			direction = "desc"
		}
		sorts = append(sorts, b.fieldName(shape.main, key.ref.column)+":"+direction)
	}
	return sorts
}

// takeOrder says which end of a queue a locked read with a limit takes.
func takeOrder(sorts []string) string {
	if len(sorts) == 0 {
		return "oldest"
	}
	field, direction, _ := strings.Cut(sorts[0], ":")
	lower := strings.ToLower(field)
	timeLike := field == "_id" || strings.Contains(lower, "created") || strings.Contains(lower, "time") || strings.Contains(lower, "date") ||
		strings.HasSuffix(lower, "_at") || strings.Contains(lower, "seq") || lower == "id" || lower == "ts"
	switch {
	case !timeLike:
		return "priority:" + field
	case direction == "desc":
		return "newest"
	}
	return "oldest"
}

// unit makes the trace lines of one shape: the base line, then one join line
// per edge the statement reads through.
func (b *sqlTraceBuilder) unit(shape sqlShape, executions int64) []TraceLine {
	coll := b.kindOfTable[shape.main]
	if coll == "" {
		return nil
	}
	base := TraceLine{Coll: coll, Weight: int(min(executions, math.MaxInt32)), Statement: shape.text, Substring: shape.substring}
	pinned := b.pinned(shape)
	var vis sqlVisibility
	switch shape.kind {
	case "insert", "replace":
		base.Op = "insert"
	case "update":
		b.fillUpdate(&base, shape, pinned)
	case "delete":
		b.fillTake(&base, shape, pinned, "delete")
	default:
		vis = b.visibility(shape)
		b.fillSelect(&base, shape, pinned)
		base.Visibility = vis.class
	}
	return append([]TraceLine{base}, b.joinLines(base, shape, vis)...)
}

func (b *sqlTraceBuilder) fillSelect(base *TraceLine, shape sqlShape, pinned []string) {
	base.By = pinned
	sorts := b.mainSorts(shape, shape.sorts)
	switch {
	case shape.lock != "" && shape.lock != "share" && shape.limit && !shape.aggregate:
		base.Op, base.Order = "take", takeOrder(sorts)
	case shape.aggregate || len(shape.groups) > 0:
		base.Op = "aggregate"
	case b.pinsKey(shape):
		base.Op = "get"
	default:
		base.Op = "list"
		if key := b.rangeField(shape); key != "" {
			base.Op, base.Key = "range", key
		}
		if len(sorts) > 0 {
			base.Sort, base.SortFrom = sorts, "fixed"
		}
	}
}

// rangeField is the main-table column a BETWEEN or comparison bounds, or "".
func (b *sqlTraceBuilder) rangeField(shape sqlShape) string {
	for _, pred := range shape.preds {
		if pred.class == "range" && pred.ref.table == shape.main && pred.ref.column != "" {
			return b.fieldName(shape.main, pred.ref.column)
		}
	}
	return ""
}

// fillTake makes a take of a DELETE or UPDATE that removes the first row of
// an order, or of one that picks its row with a locked subquery; any other
// DELETE is a delete.
func (b *sqlTraceBuilder) fillTake(base *TraceLine, shape sqlShape, pinned []string, op string) {
	base.Op, base.By = op, pinned
	if shape.limit && len(shape.sorts) > 0 {
		base.Op, base.Order = "take", takeOrder(b.mainSorts(shape, shape.sorts))
		return
	}
	for _, inner := range shape.inner {
		if inner.table == shape.main && inner.lock != "" && inner.limit {
			base.Op, base.Order = "take", takeOrder(b.mainSorts(shape, inner.sorts))
			return
		}
	}
}

func (b *sqlTraceBuilder) fillUpdate(base *TraceLine, shape sqlShape, pinned []string) {
	b.fillTake(base, shape, pinned, "update")
	if base.Op == "take" {
		return
	}
	for _, column := range shape.incCols {
		base.Inc = append(base.Inc, b.fieldName(shape.main, column))
	}
	if !b.pinsKey(shape) || len(pinned) < 2 {
		return
	}
	keyed := map[string]bool{}
	for _, column := range b.index.tables[shape.main].primaryKey {
		keyed[b.fieldName(shape.main, column)] = true
	}
	base.By = nil
	for _, field := range pinned {
		if keyed[field] || field == "_id" {
			base.By = append(base.By, field)
			continue
		}
		if base.Guard == nil {
			base.Guard = map[string]string{}
		}
		base.Guard[field] = "?"
	}
}

// joinLines makes the join lines of a shape.
func (b *sqlTraceBuilder) joinLines(base TraceLine, shape sqlShape, vis sqlVisibility) []TraceLine {
	var lines []TraceLine
	add := func(near, far, on, kind string) {
		lines = append(lines, TraceLine{Op: "join", Coll: near, Weight: base.Weight, Statement: base.Statement, Join: &TraceJoin{To: far, On: on, Kind: kind}})
	}
	switch {
	case shape.multiTable:
		for _, table := range shape.tables {
			if kind := b.kindOfTable[table]; kind != "" && kind != base.Coll {
				add(base.Coll, kind, "(multi-table write)", "nonkey")
			}
		}
		return lines
	case shape.union:
		for _, table := range shape.tables {
			if kind := b.kindOfTable[table]; kind != "" && kind != base.Coll {
				add(base.Coll, kind, "union", "nonkey")
			}
		}
	}
	seen := map[string]bool{}
	visibilityDone := false
	for _, edge := range shape.joins {
		nearKind, farKind := b.kindOfTable[edge.near.table], b.kindOfTable[edge.far.table]
		if nearKind == "" || farKind == "" || nearKind == farKind {
			continue
		}
		if vis.tables[edge.near.table] || vis.tables[edge.far.table] {
			if visibilityDone || vis.tables[edge.near.table] && vis.tables[edge.far.table] {
				continue
			}
			visibilityDone = true
			readSide, grantKind := edge.near, farKind
			if vis.tables[edge.near.table] {
				readSide, grantKind = edge.far, nearKind
			}
			add(b.kindOfTable[readSide.table], grantKind, b.fieldName(readSide.table, readSide.column), "visibility")
			lines[len(lines)-1].Visibility = vis.class
			continue
		}
		key := edge.near.table + "." + edge.near.column + ">" + edge.far.table + "." + edge.far.column
		if seen[key] {
			continue
		}
		seen[key] = true
		add(nearKind, farKind, b.fieldName(edge.near.table, edge.near.column), b.edgeKind(shape, edge))
	}
	return lines
}

// edgeKind classifies a join edge: aggregate, sort by the far side, a fetch
// by the far side's key, or a join on non-key columns.
func (b *sqlTraceBuilder) edgeKind(shape sqlShape, edge sqlJoinEdge) string {
	switch {
	case shape.aggregate || len(shape.groups) > 0:
		return "aggregate"
	case slices.ContainsFunc(shape.sorts, func(key sqlSortKey) bool { return key.ref.table == edge.far.table && key.ref.column != "" }):
		return "sort"
	case b.isKey(edge.far):
		return "pk"
	}
	return "nonkey"
}

// referencesFromJoins turns a join the log makes between a column and another
// table's key into a reference, when the schema declared none.
func (b *sqlTraceBuilder) referencesFromJoins(workload *sqlWorkload) {
	found := map[string]bool{}
	for _, stat := range workload.shapes {
		for _, edge := range stat.shape.joins {
			nearKind, farKind := b.kindOfTable[edge.near.table], b.kindOfTable[edge.far.table]
			if nearKind == "" || farKind == "" || nearKind == farKind || b.isKey(edge.near) == b.isKey(edge.far) {
				continue
			}
			holder, target := edge.near, farKind
			if b.isKey(edge.near) {
				holder, target = edge.far, nearKind
			}
			if note := b.setJoinRef(holder, target); note != "" {
				found[note] = true
			}
		}
	}
	if len(found) > 0 {
		b.notes = append(b.notes, "references the schema does not declare, found as joins in the log: "+sqlCapList(sortedKeys(found), 30))
	}
}

func (b *sqlTraceBuilder) setJoinRef(holder sqlColumnRef, target string) string {
	kind := b.kindByName[b.kindOfTable[holder.table]]
	field := b.fieldName(holder.table, holder.column)
	for position := range kind.Fields {
		if kind.Fields[position].Name == field && kind.Fields[position].Ref == nil && field != "_id" {
			kind.Fields[position].Ref = &ModelRef{To: target, ResolvePermille: 1000, Evidence: "join"}
			return fmt.Sprintf("%s.%s -> %s", kind.Name, field, target)
		}
	}
	return ""
}

// sqlVisibility is a permission predicate found in a read (spec section 5.4).
type sqlVisibility struct {
	class string
	// tables are the grant table and the membership tables behind it.
	tables map[string]bool
}

// sqlPrincipalNames are the kinds that act: a pinned reference to one of them
// is who is reading. It is the one heuristic of the visibility rule.
var sqlPrincipalNames = []string{"user", "member", "person", "people", "principal", "group", "role", "team", "profile", "employee", "login"}

// sqlPermissionWords name a permission column.
var sqlPermissionWords = []string{"perm", "access", "role", "level", "rights"}

func sqlIsPrincipal(kind string) bool {
	name := strings.ToLower(kind)
	name = strings.TrimSuffix(strings.TrimSuffix(name, "ies"), "s")
	return slices.ContainsFunc(sqlPrincipalNames, func(word string) bool { return name == strings.TrimSuffix(word, "s") })
}

// refFields lists the fields of a kind that refer to another kind.
func refFields(kind *ModelKind) []ModelField {
	var fields []ModelField
	for _, field := range kind.Fields {
		if field.Ref != nil {
			fields = append(fields, field)
		}
	}
	return fields
}

// pinnedOn reports a condition on a column of a table that fixes it or
// restricts it by a subquery, which is how a principal is passed.
func (b *sqlTraceBuilder) pinnedOn(shape sqlShape, table, field string) bool {
	return slices.ContainsFunc(shape.preds, func(pred sqlPredicate) bool {
		return pred.ref.table == table && b.fieldName(table, pred.ref.column) == field && (pred.class == "eq" || pred.class == "in" || pred.class == "subquery")
	})
}

// visibility finds a grant table that the read goes through, with a principal
// pinned by a parameter, and says which of the four predicates it is.
func (b *sqlTraceBuilder) visibility(shape sqlShape) sqlVisibility {
	for _, grant := range shape.tables {
		kindName := b.kindOfTable[grant]
		kind := b.kindByName[kindName]
		if grant == shape.main || kind == nil || !b.joinedToRead(shape, grant) {
			continue
		}
		refs := refFields(kind)
		principal := slices.IndexFunc(refs, func(field ModelField) bool {
			return sqlIsPrincipal(field.Ref.To) && field.Ref.To != b.kindOfTable[shape.main] && b.pinnedOn(shape, grant, field.Name)
		})
		if len(refs) < 2 || principal < 0 {
			continue
		}
		class, evidence := b.visibilityClass(shape, kind, refs, refs[principal])
		if class == "" {
			continue
		}
		b.notes = append(b.notes, fmt.Sprintf("%s is read through the grant table %s (%s)", b.kindOfTable[shape.main], kindName, evidence))
		return sqlVisibility{class: class, tables: b.visibilityTables(shape, grant)}
	}
	return sqlVisibility{}
}

// joinedToRead reports an edge between the table and another table of the read.
func (b *sqlTraceBuilder) joinedToRead(shape sqlShape, table string) bool {
	return slices.ContainsFunc(shape.joins, func(edge sqlJoinEdge) bool {
		nearIs, farIs := edge.near.table == table, edge.far.table == table
		return nearIs != farIs
	})
}

// visibilityTables are the grant table and the tables joined to it that carry
// a pinned condition, such as the membership table behind a group.
func (b *sqlTraceBuilder) visibilityTables(shape sqlShape, grant string) map[string]bool {
	tables := map[string]bool{grant: true}
	for _, edge := range shape.joins {
		other := edge.far.table
		if edge.far.table == grant {
			other = edge.near.table
		} else if edge.near.table != grant {
			continue
		}
		if other != shape.main && slices.ContainsFunc(shape.preds, func(pred sqlPredicate) bool {
			return pred.ref.table == other && (pred.class == "eq" || pred.class == "in")
		}) {
			tables[other] = true
		}
	}
	return tables
}

// visibilityClass applies section 5.4: membership has two references and no
// permission column; a grant that names the read table is per object, scoped
// when the read pins a container; a grant that names the container is a
// container grant.
func (b *sqlTraceBuilder) visibilityClass(shape sqlShape, grant *ModelKind, refs []ModelField, principal ModelField) (string, string) {
	permission := ""
	for _, field := range grant.Fields {
		if field.Ref == nil && slices.ContainsFunc(sqlPermissionWords, func(word string) bool { return strings.Contains(strings.ToLower(field.Name), word) }) {
			permission = field.Name
			break
		}
	}
	mainKind := b.kindByName[b.kindOfTable[shape.main]]
	evidence := "principal " + principal.Name
	if permission != "" {
		evidence += ", permission column " + permission
	}
	if permission == "" {
		if len(refs) == 2 {
			return "membership", evidence + ", two references and no permission column"
		}
		return "", ""
	}
	for _, field := range refs {
		if field.Name == principal.Name {
			continue
		}
		switch {
		case field.Ref.To == mainKind.Name:
			for _, own := range refFields(mainKind) {
				if b.pinnedOn(shape, shape.main, own.Name) {
					return "object_scoped", evidence + ", per-object grant with the container " + own.Name + " pinned"
				}
			}
			return "object_global", evidence + ", per-object grant with no container pinned"
		case slices.ContainsFunc(refFields(mainKind), func(own ModelField) bool { return own.Ref.To == field.Ref.To }):
			return "container", evidence + ", grant on the container " + field.Ref.To
		}
	}
	return "", ""
}
