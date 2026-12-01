package cli

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// profileRefusal is one profiler document the converter does not turn into a
// trace line. The reason names the operation or the construct, never a value
// from the document: the dump may hold personal data, and the converter's
// output must not (spec section 4.2, the trace is shape only).
type profileRefusal struct {
	document int
	reason   string
}

// profileFilter is the shape of a filter document: the fields it selects on and,
// separately, the fields it reads a range of. No value of the filter is kept.
type profileFilter struct {
	equal, ranged []string
	substring     bool
}

// fields is every selected field, equality first, in name order.
func (f profileFilter) fields() []string {
	all := slices.Concat(f.equal, f.ranged)
	slices.Sort(all)
	return slices.Compact(all)
}

// profileRangeOperators are the comparison operators that read a span of a field.
var profileRangeOperators = []string{"$gt", "$gte", "$lt", "$lte"}

// profileUnsupportedFilterKeys are filter operators whose access path the trace
// cannot describe in one line.
var profileUnsupportedFilterKeys = map[string]string{
	"$or":         "an $or filter has several access paths; write one trace line per branch by hand",
	"$nor":        "a $nor filter has several access paths; write the trace line by hand",
	"$expr":       "an $expr filter computes over fields; write the trace line by hand",
	"$where":      "a $where filter runs code; write the trace line by hand",
	"$jsonSchema": "a $jsonSchema filter validates documents; write the trace line by hand",
}

// profileFilterShape reads a filter document into its shape. An unsupported
// operator is returned as a reason, with the operator's name and no value.
func profileFilterShape(filter bson.Raw) (profileFilter, string) {
	var shape profileFilter
	elements, err := filter.Elements()
	if err != nil {
		return shape, "the filter is not a readable document"
	}
	for _, element := range elements {
		key := element.Key()
		if reason, unsupported := profileUnsupportedFilterKeys[key]; unsupported {
			return shape, reason
		}
		switch {
		case key == "$and":
			if reason := profileAndShape(element.Value(), &shape); reason != "" {
				return shape, reason
			}
		case key == "$text":
			shape.substring = true
		case strings.HasPrefix(key, "$"):
			// $comment and the other top-level markers select nothing.
		default:
			profileFieldShape(key, element.Value(), &shape)
		}
	}
	return shape, ""
}

// profileAndShape merges the members of an $and into shape.
func profileAndShape(value bson.RawValue, shape *profileFilter) string {
	members, ok := value.ArrayOK()
	if !ok {
		return "an $and filter is not a list"
	}
	elements, err := members.Elements()
	if err != nil {
		return "an $and filter is not readable"
	}
	for _, element := range elements {
		member, ok := element.Value().DocumentOK()
		if !ok {
			return "an $and member is not a document"
		}
		inner, reason := profileFilterShape(member)
		if reason != "" {
			return reason
		}
		shape.equal = append(shape.equal, inner.equal...)
		shape.ranged = append(shape.ranged, inner.ranged...)
		shape.substring = shape.substring || inner.substring
	}
	return ""
}

// profileFieldShape classifies one field's condition: operators that compare a
// span are a range, $regex is a substring match, anything else selects the field.
func profileFieldShape(field string, condition bson.RawValue, shape *profileFilter) {
	document, isDocument := condition.DocumentOK()
	if !isDocument {
		shape.equal = append(shape.equal, field)
		return
	}
	elements, err := document.Elements()
	if err != nil || len(elements) == 0 || !strings.HasPrefix(elements[0].Key(), "$") {
		shape.equal = append(shape.equal, field)
		return
	}
	ranged, selected := false, false
	for _, element := range elements {
		switch operator := element.Key(); {
		case slices.Contains(profileRangeOperators, operator):
			ranged = true
		case operator == "$regex":
			shape.substring = true
			selected = true
		default:
			selected = true
		}
	}
	if ranged {
		shape.ranged = append(shape.ranged, field)
	}
	if selected {
		shape.equal = append(shape.equal, field)
	}
}

// profileSortKeys turns a sort document into "field:asc" / "field:desc" entries.
func profileSortKeys(sort bson.RawValue) ([]string, string) {
	document, ok := sort.DocumentOK()
	if !ok {
		return nil, ""
	}
	elements, err := document.Elements()
	if err != nil {
		return nil, "the sort is not a readable document"
	}
	var keys []string
	for _, element := range elements {
		direction, ok := element.Value().AsInt64OK()
		if !ok || (direction != 1 && direction != -1) {
			return nil, "a sort by a computed score ($meta) has no trace form; write the trace line by hand"
		}
		suffix := ":asc"
		if direction < 0 {
			suffix = ":desc"
		}
		keys = append(keys, element.Key()+suffix)
	}
	return keys, ""
}

// profileLimit reads a limit of any numeric type; 0 means no limit.
func profileLimit(value bson.RawValue) int {
	count, ok := value.AsInt64OK()
	if !ok || count < 0 || count > 1<<31 {
		return 0
	}
	return int(count)
}

// profileTimeLike says whether a sort field is a time, so a queue ordered by it
// is oldest-first or newest-first; any other field orders by priority.
func profileTimeLike(field string) bool {
	lower := strings.ToLower(field)
	switch lower {
	case "_id", "ts", "time", "timestamp", "date", "datetime", "created", "createdat", "enqueued", "queued":
		return true
	}
	for _, suffix := range []string{"_at", "_ts", "_time", "_date"} {
		if strings.HasSuffix(lower, suffix) {
			return true
		}
	}
	return strings.HasPrefix(lower, "created") || strings.HasPrefix(lower, "enqueued")
}

// profileTakeOrder names which element a consuming read takes, from its first sort key.
func profileTakeOrder(sortKeys []string) string {
	field, direction, _ := strings.Cut(sortKeys[0], ":")
	if !profileTimeLike(field) {
		return "priority:" + field
	}
	if direction == "asc" {
		return "oldest"
	}
	return "newest"
}

// profileReadLine is the trace line of a read with a filter, a sort and a limit:
// a key read, a range read or a list.
func profileReadLine(coll string, filter profileFilter, sortKeys []string, limit int) TraceLine {
	line := TraceLine{Coll: coll, By: filter.equal, Sort: sortKeys, Limit: limit, Substring: filter.substring}
	slices.Sort(line.By)
	line.By = slices.Compact(line.By)
	switch {
	case len(filter.ranged) > 0:
		slices.Sort(filter.ranged)
		line.Op, line.Key = "range", filter.ranged[0]
		line.By = slices.DeleteFunc(line.By, func(name string) bool { return name == line.Key })
	case slices.Equal(line.By, []string{"_id"}) && len(sortKeys) == 0 && limit <= 1:
		line.Op, line.Limit = "get", 0
	default:
		line.Op = "list"
	}
	return line
}

// profileLines converts one profiler document into zero or more trace lines, or
// the reason it is refused.
func profileLines(document bson.Raw, onlyDB string) ([]TraceLine, string, string) {
	namespace, _ := document.Lookup("ns").StringValueOK()
	database, coll, found := strings.Cut(namespace, ".")
	if !found || coll == "" {
		return nil, "", "the document names no namespace (ns), so it is not a recorded operation"
	}
	if onlyDB != "" && database != onlyDB {
		return nil, database, ""
	}
	operation, _ := document.Lookup("op").StringValueOK()
	command, hasCommand := document.Lookup("command").DocumentOK()
	if !hasCommand {
		return nil, database, "the document has no command member; this converter reads the profiler of MongoDB 3.6 and later"
	}
	if strings.HasPrefix(coll, "system.") {
		return nil, database, "an operation on a system collection is not application data"
	}
	lines, reason := profileOperation(operation, coll, command)
	return lines, database, reason
}

// profileOperation dispatches on the profiler's op word.
func profileOperation(operation, coll string, command bson.Raw) ([]TraceLine, string) {
	switch operation {
	case "query":
		return profileFind(coll, command)
	case "insert":
		return []TraceLine{{Op: "insert", Coll: coll}}, ""
	case "update":
		return profileWrites(coll, "update", "updates", command)
	case "remove":
		return profileWrites(coll, "delete", "deletes", command)
	case "getmore":
		return nil, "a getMore continues the find that started it, which is counted on its own line"
	case "command":
		return profileCommand(coll, command)
	}
	return nil, fmt.Sprintf("the operation %q is not one this converter reads (query, insert, update, remove, command)", operation)
}

// profileCommand handles the op "command" documents that touch data.
func profileCommand(coll string, command bson.Raw) ([]TraceLine, string) {
	elements, err := command.Elements()
	if err != nil || len(elements) == 0 {
		return nil, "the command document is not readable"
	}
	name := elements[0].Key()
	switch strings.ToLower(name) {
	case "find":
		return profileFind(coll, command)
	case "aggregate":
		return profileAggregate(coll, command)
	case "count", "distinct":
		return profileCount(coll, command)
	case "findandmodify":
		return profileFindAndModify(coll, command)
	}
	return nil, fmt.Sprintf("the command %q is not an operation on data", name)
}

// profileFind converts a find: its filter, sort and limit.
func profileFind(coll string, command bson.Raw) ([]TraceLine, string) {
	filter, reason := profileFilterShape(profileMember(command, "filter"))
	if reason != "" {
		return nil, reason
	}
	sortKeys, reason := profileSortKeys(command.Lookup("sort"))
	if reason != "" {
		return nil, reason
	}
	return []TraceLine{profileReadLine(coll, filter, sortKeys, profileLimit(command.Lookup("limit")))}, ""
}

// profileMember is a document-valued member, or an empty document when it is absent.
func profileMember(command bson.Raw, name string) bson.Raw {
	member, ok := command.Lookup(name).DocumentOK()
	if !ok {
		return bson.Raw{5, 0, 0, 0, 0}
	}
	return member
}

// profileAggregate converts a pipeline of the stages a trace can describe. A
// $group makes it an aggregate line; $match, $sort and $limit make it a read.
func profileAggregate(coll string, command bson.Raw) ([]TraceLine, string) {
	stages, ok := command.Lookup("pipeline").ArrayOK()
	if !ok {
		return nil, "the aggregate has no pipeline"
	}
	elements, err := stages.Elements()
	if err != nil {
		return nil, "the pipeline is not readable"
	}
	var filter profileFilter
	var sortKeys []string
	limit, grouped := 0, false
	for _, element := range elements {
		stage, ok := element.Value().DocumentOK()
		if !ok {
			return nil, "a pipeline stage is not a document"
		}
		name, reason := profileStage(stage, &filter, &sortKeys, &limit, &grouped)
		if reason != "" {
			return nil, fmt.Sprintf("the stage %s %s", name, reason)
		}
	}
	line := profileReadLine(coll, filter, sortKeys, limit)
	if grouped {
		line = TraceLine{Op: "aggregate", Coll: coll, By: filter.fields()}
	}
	return []TraceLine{line}, ""
}

// profileStage folds one pipeline stage into the accumulated shape. It returns
// the stage's name and a reason when the stage has no trace form.
func profileStage(stage bson.Raw, filter *profileFilter, sortKeys *[]string, limit *int, grouped *bool) (string, string) {
	pair, err := stage.Elements()
	if err != nil || len(pair) != 1 {
		return "", "is not a single-stage document"
	}
	name, value := pair[0].Key(), pair[0].Value()
	switch name {
	case "$match":
		document, _ := value.DocumentOK()
		matched, reason := profileFilterShape(document)
		if reason != "" {
			return name, "has a filter the trace cannot describe: " + reason
		}
		filter.equal, filter.ranged = append(filter.equal, matched.equal...), append(filter.ranged, matched.ranged...)
		filter.substring = filter.substring || matched.substring
	case "$sort":
		keys, reason := profileSortKeys(value)
		if reason != "" {
			return name, reason
		}
		*sortKeys = keys
	case "$limit":
		*limit = profileLimit(value)
	case "$group", "$count", "$sortByCount", "$bucket", "$bucketAuto":
		*grouped = true
	case "$skip", "$project", "$addFields", "$set", "$unset", "$replaceRoot", "$replaceWith", "$sample":
	default:
		return name, "has no trace form (a join or a write stage); write the trace line by hand"
	}
	return name, ""
}

// profileCount converts count and distinct, which reduce many documents to one answer.
func profileCount(coll string, command bson.Raw) ([]TraceLine, string) {
	filter, reason := profileFilterShape(profileMember(command, "query"))
	if reason != "" {
		return nil, reason
	}
	return []TraceLine{{Op: "aggregate", Coll: coll, By: filter.fields()}}, ""
}

// profileFindAndModify converts findAndModify. With a sort it takes the next
// element, the claim-the-next-one idiom of a queue; without one it is a plain
// update or delete by filter.
func profileFindAndModify(coll string, command bson.Raw) ([]TraceLine, string) {
	filter, reason := profileFilterShape(profileMember(command, "query"))
	if reason != "" {
		return nil, reason
	}
	sortKeys, reason := profileSortKeys(command.Lookup("sort"))
	if reason != "" {
		return nil, reason
	}
	removes, _ := command.Lookup("remove").BooleanOK()
	_, updates := command.Lookup("update").DocumentOK()
	by := filter.fields()
	switch {
	case len(sortKeys) > 0 && (removes || updates):
		return []TraceLine{{Op: "take", Coll: coll, By: by, Order: profileTakeOrder(sortKeys)}}, ""
	case removes:
		return []TraceLine{{Op: "delete", Coll: coll, By: by}}, ""
	}
	return []TraceLine{{Op: "update", Coll: coll, By: by, Inc: profileIncrements(command.Lookup("update"))}}, ""
}

// profileWrites converts an update or delete command: one trace line per
// statement of its batch.
func profileWrites(coll, op, batchMember string, command bson.Raw) ([]TraceLine, string) {
	// MongoDB 3.6 and later write one profile entry per statement, with q and u (or
	// q and limit) directly under command; the batch form is kept for dumps that
	// carry the whole command.
	statements := []bson.Raw{command}
	if batch, ok := command.Lookup(batchMember).ArrayOK(); ok {
		elements, err := batch.Elements()
		if err != nil {
			return nil, "the statement batch is not readable"
		}
		statements = statements[:0]
		for _, element := range elements {
			statement, _ := element.Value().DocumentOK()
			statements = append(statements, statement)
		}
	}
	var lines []TraceLine
	for _, statement := range statements {
		filter, reason := profileFilterShape(profileMember(statement, "q"))
		if reason != "" {
			return nil, reason
		}
		line := TraceLine{Op: op, Coll: coll, By: filter.fields()}
		if op == "update" {
			line.Inc = profileIncrements(statement.Lookup("u"))
		}
		lines = append(lines, line)
	}
	return lines, ""
}

// profileIncrements lists the fields an update increments by hand.
func profileIncrements(update bson.RawValue) []string {
	document, ok := update.DocumentOK()
	if !ok {
		return nil
	}
	increments, ok := document.Lookup("$inc").DocumentOK()
	if !ok {
		return nil
	}
	elements, err := increments.Elements()
	if err != nil {
		return nil
	}
	var fields []string
	for _, element := range elements {
		fields = append(fields, element.Key())
	}
	slices.Sort(fields)
	return fields
}

// profileGroups collects trace lines, merging identical shapes into one line
// whose weight is how often it was seen, in the order the shapes first appeared.
type profileGroups struct {
	order   []string
	byShape map[string]*TraceLine
}

func (g *profileGroups) add(line TraceLine) error {
	line.Ordinal, line.Weight = 0, 0
	key, err := json.Marshal(line)
	if err != nil {
		return fmt.Errorf("encode a trace line: %w", err)
	}
	if g.byShape == nil {
		g.byShape = map[string]*TraceLine{}
	}
	existing, seen := g.byShape[string(key)]
	if !seen {
		g.order = append(g.order, string(key))
		line.Weight = 0
		existing = &line
		g.byShape[string(key)] = existing
	}
	existing.Weight++
	return nil
}

// lines returns the grouped trace lines; a shape seen once carries no weight,
// because the trace reads an absent weight as 1.
func (g *profileGroups) lines() []TraceLine {
	out := make([]TraceLine, 0, len(g.order))
	for _, key := range g.order {
		line := *g.byShape[key]
		if line.Weight == 1 {
			line.Weight = 0
		}
		out = append(out, line)
	}
	return out
}
