package cli

import (
	"fmt"
	"slices"
	"strings"
)

// sqlVariant is one shape of a possible family, with the parts that may vary.
type sqlVariant struct {
	stat   *sqlShapeStat
	weight int64
	// preds are the main-table columns the statement filters on, sorted.
	preds  []string
	sorts  []string
	groups []string
}

// sqlFamilyKey is what the members of a family share: the main table, the
// join set and the select list (spec section 5.3). An aggregate's select
// list names its grouped column, which is what varies, so it is left out.
func sqlFamilyKey(shape sqlShape) string {
	edges := make([]string, len(shape.joins))
	for position, edge := range shape.joins {
		edges[position] = edge.near.table + "." + edge.near.column + ">" + edge.far.table + "." + edge.far.column
	}
	slices.Sort(edges)
	selected := shape.selectText
	if shape.aggregate {
		selected = "(aggregate)"
	}
	return shape.main + "|" + strings.Join(edges, ",") + "|" + selected
}

// eligibleForFamily keeps out what is not a variation of one search: reads by
// a key, locked reads, unions, and anything the reader did not understand.
func (b *sqlTraceBuilder) eligibleForFamily(stat *sqlShapeStat, remaining map[int]int64) bool {
	shape := stat.shape
	for _, inner := range shape.inner {
		if inner.lock != "" {
			return false
		}
	}
	return stat.understood && shape.kind == "select" && shape.lock == "" && !shape.union && !shape.innerUnion && remaining[stat.id] > 0 &&
		b.kindOfTable[shape.main] != "" && !b.pinsKey(shape)
}

func (b *sqlTraceBuilder) variantOf(stat *sqlShapeStat, weight int64) *sqlVariant {
	shape := stat.shape
	variant := &sqlVariant{stat: stat, weight: weight, sorts: b.mainSorts(shape, shape.sorts)}
	for _, pred := range shape.preds {
		switch pred.class {
		case "eq", "in", "like", "range", "null":
			if field := b.fieldName(shape.main, pred.ref.column); pred.ref.table == shape.main && !slices.Contains(variant.preds, field) {
				variant.preds = append(variant.preds, field)
			}
		}
	}
	for _, ref := range shape.groups {
		variant.groups = append(variant.groups, ref.table+"."+b.fieldName(ref.table, ref.column))
	}
	slices.Sort(variant.preds)
	slices.Sort(variant.groups)
	return variant
}

// families merges the shapes that differ only in what a search varies into
// one line each, and says which shapes it consumed.
func (b *sqlTraceBuilder) families(stats []*sqlShapeStat, remaining map[int]int64) ([][]TraceLine, map[int]bool) {
	byKey := map[string][]*sqlVariant{}
	var order []string
	for _, stat := range stats {
		if !b.eligibleForFamily(stat, remaining) {
			continue
		}
		key := sqlFamilyKey(stat.shape)
		if _, seen := byKey[key]; !seen {
			order = append(order, key)
		}
		byKey[key] = append(byKey[key], b.variantOf(stat, remaining[stat.id]))
	}
	consumed := map[int]bool{}
	var units [][]TraceLine
	for _, key := range order {
		unit := b.mergeFamily(byKey[key])
		if unit == nil {
			continue
		}
		for _, variant := range byKey[key] {
			consumed[variant.stat.id] = true
		}
		units = append(units, unit)
	}
	return units, consumed
}

// mergeFamily makes the one line of a family, or nil when the variation is
// too small to say anything: fewer than three predicate sets, three sort
// columns or two groupings.
func (b *sqlTraceBuilder) mergeFamily(variants []*sqlVariant) []TraceLine {
	predSets, sortColumns, groupSets := map[string]bool{}, map[string]bool{}, map[string]bool{}
	var total int64
	for _, variant := range variants {
		predSets[strings.Join(variant.preds, ",")] = true
		for _, spec := range variant.sorts {
			column, _, _ := strings.Cut(spec, ":")
			sortColumns[column] = true
		}
		if len(variant.groups) > 0 {
			groupSets[strings.Join(variant.groups, ",")] = true
		}
		total += variant.weight
	}
	filtersOn := len(predSets) >= b.th.SQLFamilyFilterVariants
	sortOn := len(sortColumns) >= b.th.SQLFamilySortColumns
	groupOn := len(groupSets) >= b.th.SQLFamilyGroupVariants
	if len(variants) < 2 || !filtersOn && !sortOn && !groupOn {
		return nil
	}
	lead := leadVariant(variants)
	unit := b.unit(lead.stat.shape, total)
	base := &unit[0]
	base.Op, base.Key, base.Order = "list", "", ""
	if lead.stat.shape.aggregate || len(lead.stat.shape.groups) > 0 {
		base.Op = "aggregate"
	}
	b.mergeFilters(base, variants)
	b.mergeSorts(base, variants, sortOn)
	for position := range unit {
		unit[position].Dynamic = unit[position].Dynamic || groupOn
		unit[position].Statement += fmt.Sprintf(" (and %d similar statements)", len(variants)-1)
	}
	b.notes = append(b.notes, sqlFamilyNote(variants, b.kindOfTable[lead.stat.shape.main], filtersOn, sortOn, groupOn))
	return unit
}

// mergeFilters puts the columns every variant filters on in by and the rest
// in optional filters, and keeps a substring match any variant makes.
func (b *sqlTraceBuilder) mergeFilters(base *TraceLine, variants []*sqlVariant) {
	every, seen := map[string]int{}, []string{}
	for _, variant := range variants {
		base.Substring = base.Substring || variant.stat.shape.substring
		for _, field := range variant.preds {
			if every[field] == 0 {
				seen = append(seen, field)
			}
			every[field]++
		}
	}
	slices.Sort(seen)
	base.By, base.Filters = nil, nil
	for _, field := range seen {
		if every[field] == len(variants) {
			base.By = append(base.By, field)
		} else {
			base.Filters = append(base.Filters, TraceFilter{Field: field, Optional: true})
		}
	}
}

// mergeSorts says whose sort a family has: the client's when the sort varies
// over enough columns, else the one sort the variants share.
func (b *sqlTraceBuilder) mergeSorts(base *TraceLine, variants []*sqlVariant, sortOn bool) {
	base.Sort, base.SortFrom = nil, ""
	if base.Op == "aggregate" {
		return
	}
	switch {
	case sortOn:
		for _, variant := range variants {
			for _, spec := range variant.sorts {
				if !slices.Contains(base.Sort, spec) {
					base.Sort = append(base.Sort, spec)
				}
			}
		}
		slices.Sort(base.Sort)
		base.SortFrom = "client"
	default:
		lead := leadVariant(variants)
		if len(lead.sorts) > 0 {
			base.Sort, base.SortFrom = lead.sorts, "fixed"
		}
	}
}

func sqlFamilyNote(variants []*sqlVariant, kind string, filtersOn, sortOn, groupOn bool) string {
	var varies []string
	if filtersOn {
		varies = append(varies, "which columns they filter on, so the extra filters are optional")
	}
	if sortOn {
		varies = append(varies, "their sort")
	}
	if groupOn {
		varies = append(varies, "their grouping, so the aggregate is dynamic")
	}
	note := fmt.Sprintf("%d statement shapes on %s vary in %s: read as one list", len(variants), kind, strings.Join(varies, " and "))
	if sortOn {
		note += "; a log cannot tell a sort the client chooses from one the application stores, so change sort_from to setting in the saved model if the sort is a stored setting"
	}
	return note
}

// leadVariant is the heaviest variant, the one with the smaller text on a tie,
// so the choice does not depend on the order of the log.
func leadVariant(variants []*sqlVariant) *sqlVariant {
	lead := variants[0]
	for _, variant := range variants {
		if variant.weight > lead.weight || variant.weight == lead.weight && variant.stat.shape.text < lead.stat.shape.text {
			lead = variant
		}
	}
	return lead
}
