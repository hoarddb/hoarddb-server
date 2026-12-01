package cli

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// PlanWorkload is the share of a query log's executions that each kind of
// read has, with what the reader did not understand (spec section 6).
type PlanWorkload struct {
	Understood    int64  `json:"understood_executions"`
	Seek          int64  `json:"seek_or_keyed_batch"`
	Merge         int64  `json:"merge_or_scatter"`
	Scan          int64  `json:"scan"`
	WillNotPort   int64  `json:"will_not_port"`
	Writes        int64  `json:"writes_set_aside"`
	NotUnderstood int64  `json:"not_understood"`
	Text          string `json:"text"`
}

// PlanSourceMap says, per bucket, which tables it reads and which statement
// shapes are behind each decision (spec section 7).
type PlanSourceMap struct {
	Buckets []PlanSourceBucket `json:"buckets"`
}

// PlanSourceBucket is one bucket's tables and the entries behind it.
type PlanSourceBucket struct {
	Bucket  string            `json:"bucket"`
	Tables  []string          `json:"tables"`
	Entries []PlanSourceEntry `json:"entries"`
}

// PlanSourceEntry is one decision, the table or column it came from and, when
// a statement shape is behind it, that shape cut at 160 bytes and how often it ran.
type PlanSourceEntry struct {
	Decision   string `json:"decision"`
	From       string `json:"from,omitempty"`
	Statement  string `json:"statement,omitempty"`
	Executions int64  `json:"executions,omitempty"`
}

// planCostRank orders the classes a statement can have, worst last.
const (
	classSeek = iota + 1
	classMerge
	classScan
	classWillNotPort
	// classWrite is a write that no atomic rule has failed: it has no read to serve.
	classWrite
)

var planWontLine = regexp.MustCompile(`trace line (\d+)`)

// planLineClasses gives each trace line the worst cost class of its reductions
// and the lines that have no reduction at all.
func planLineClasses(model *PlanModel, plan Plan) map[int]int {
	classes := map[int]int{}
	rank := map[string]int{"seek": classSeek, "keyed batch": classSeek, "merge": classMerge, "scatter": classMerge, "scan": classScan}
	for _, row := range plan.Reductions {
		for _, ordinal := range row.Lines {
			classes[ordinal] = max(classes[ordinal], rank[row.CostClass])
		}
	}
	for _, text := range plan.WontPort {
		if match := planWontLine.FindStringSubmatch(text); match != nil {
			ordinal, _ := strconv.Atoi(match[1])
			classes[ordinal] = classWillNotPort
		}
	}
	groups := map[string][]TraceLine{}
	for _, line := range model.Trace {
		if line.AtomicWith != "" {
			groups[line.AtomicWith] = append(groups[line.AtomicWith], line)
		}
	}
	for _, lines := range groups {
		kinds, guarded := map[string]bool{}, false
		for _, line := range lines {
			kinds[line.Coll] = true
			guarded = guarded || len(line.Guard) > 0
		}
		if len(kinds) > 1 && !guarded {
			for _, line := range lines {
				classes[line.Ordinal] = classWillNotPort
			}
		}
	}
	return classes
}

// planWorkloadShare counts the executions of each class: a base line and the
// join lines that follow it are one statement, with the worst class of them.
func planWorkloadShare(model *PlanModel, plan Plan, th PlanThresholds) *PlanWorkload {
	classes := planLineClasses(model, plan)
	totals := map[int]int64{}
	var current TraceLine
	unitClass, unitOpen := 0, false
	flush := func() {
		if !unitOpen {
			return
		}
		class := unitClass
		switch {
		case class != 0:
		case current.Op == "insert" || current.Op == "update" || current.Op == "delete":
			class = classWrite
		case current.Op == "aggregate":
			// A count with no maintained counter behind it reads every row.
			class = classScan
		default:
			class = classSeek
		}
		totals[class] += int64(planTraceWeight(current))
	}
	for _, line := range model.Trace {
		if line.Join == nil || !unitOpen || line.Statement != current.Statement {
			flush()
			current, unitClass, unitOpen = line, 0, true
		}
		unitClass = max(unitClass, classes[line.Ordinal])
	}
	flush()
	workload := &PlanWorkload{Seek: totals[classSeek], Merge: totals[classMerge], Scan: totals[classScan], WillNotPort: totals[classWillNotPort]}
	workload.Writes = totals[classWrite]
	workload.Understood = workload.Seek + workload.Merge + workload.Scan + workload.WillNotPort + workload.Writes
	for _, count := range model.Log.NotUnderstood {
		workload.NotUnderstood += count.Executions
	}
	workload.NotUnderstood += model.Log.OtherShapes
	workload.Text = planWorkloadText(workload, th)
	return workload
}

// planPercent writes a share as "40" or "61.5", from integer arithmetic.
func planPercent(part, total int64) string {
	if total <= 0 {
		return "0"
	}
	permille := part * 1000 / total
	if permille%10 == 0 {
		return strconv.FormatInt(permille/10, 10)
	}
	return fmt.Sprintf("%d.%d", permille/10, permille%10)
}

func planWorkloadText(workload *PlanWorkload, th PlanThresholds) string {
	reads := workload.Understood - workload.Writes
	text := fmt.Sprintf("Workload: of %s understood statement executions in the log, %s %% are seeks or keyed batches, %s %% are merges or scatters, %s %% are scans and %s %% will not port",
		planCount(reads), planPercent(workload.Seek, reads), planPercent(workload.Merge, reads),
		planPercent(workload.Scan, reads), planPercent(workload.WillNotPort, reads))
	if workload.Writes > 0 {
		text += fmt.Sprintf(" (%s writes are set aside: they have no read to serve)", planCount(workload.Writes))
	}
	if workload.NotUnderstood == 0 {
		return text + "."
	}
	all := workload.Understood + workload.NotUnderstood
	text += fmt.Sprintf("; %s %% of all executions were not understood", planPercent(workload.NotUnderstood, all))
	if workload.NotUnderstood*1000/all > int64(th.SQLNotUnderstoodPermille) {
		text += fmt.Sprintf(", so the verdict rests on the other %s %%", planPercent(workload.Understood, all))
	}
	return text + "."
}

// planApplyUnserved is Q2: when scans and reads that will not port are at
// least half of the understood executions, the verdict is not a good
// candidate. It is the one place where how often a statement runs decides, and
// only a log measures that.
func planApplyUnserved(plan *Plan, workload *PlanWorkload, th PlanThresholds) {
	unserved, reads := workload.Scan+workload.WillNotPort, workload.Understood-workload.Writes
	if reads == 0 || unserved*1000/reads < int64(th.SQLUnservedPermille) {
		return
	}
	plan.Scorecard.Verdict = verdictNo
	plan.Scorecard.Reason = planPercent(unserved, reads) + " % of statement executions in the log have no hoardDB read that serves them"
	plan.Scorecard.DecidedBy = "Decided by the workload, not by one trace line: " + plan.Scorecard.Reason + "."
}

// planLogInputsLimit replaces the first limit for a plan made from a log: the
// weights are the log's, not the ones a person gave.
const planLogInputsLimit = "This verdict is built on what the inputs claim: the schema, and the statements in the log with how often each ran. It does not see which statements are on the admin surface (every shape counts as primary; mark an admin line in the saved model), the fans you supplied, or any query the log did not capture. A line left out can only make the verdict kinder."

// planLogLimits is what a query log cannot show, printed with the verdict.
func planLogLimits(limits []string, log *ModelLog) []string {
	for position, limit := range limits {
		if strings.HasPrefix(limit, "This verdict is built on what the inputs claim") {
			limits[position] = planLogInputsLimit
		}
	}
	if log.First == "" {
		return append(limits, "The log has no timestamps, so the window it covers is not known: a report that runs monthly may be missing from it.")
	}
	return append(limits, fmt.Sprintf("The log covers %s to %s: a report that runs monthly, or a screen nobody opened in that window, is not in it, so its reads are missing and the verdict can only be kinder.", log.First, log.Last))
}

// planCutStatement cuts a statement at 160 bytes, on a rune boundary.
func planCutStatement(text string) string {
	const limit = 160
	if len(text) <= limit {
		return text
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + "…"
}

// planSourceMap says which tables and which statement shapes are behind each
// bucket and store field of the plan.
func planSourceMap(model *PlanModel, kinds []PlanKind) *PlanSourceMap {
	byName := map[string]ModelKind{}
	for _, kind := range model.Kinds {
		byName[kind.Name] = kind
	}
	lineOf := map[int]TraceLine{}
	for _, line := range model.Trace {
		lineOf[line.Ordinal] = line
	}
	shapes := func(decision, from string, signals []PlanSignal, detectors ...string) []PlanSourceEntry {
		seen := map[int]bool{}
		var entries []PlanSourceEntry
		for _, signal := range signals {
			if !slices.Contains(detectors, signal.Detector) {
				continue
			}
			for _, ordinal := range signal.Lines {
				if line, ok := lineOf[ordinal]; ok && !seen[ordinal] {
					seen[ordinal] = true
					entries = append(entries, PlanSourceEntry{Decision: decision, From: from, Statement: planCutStatement(line.Statement), Executions: int64(planTraceWeight(line))})
				}
			}
		}
		slices.SortStableFunc(entries, func(a, b PlanSourceEntry) int {
			if a.Executions != b.Executions {
				return int(b.Executions - a.Executions)
			}
			return strings.Compare(a.Statement, b.Statement)
		})
		return entries
	}
	sourceMap := &PlanSourceMap{}
	for _, kind := range kinds {
		bucket := PlanSourceBucket{Bucket: kind.Name}
		for _, source := range kind.Sources {
			bucket.Tables = append(bucket.Tables, byName[source].Tables...)
			for _, field := range byName[source].Fields {
				if field.Name == "_id" && field.Column != "" {
					bucket.Entries = append(bucket.Entries, PlanSourceEntry{Decision: "key (_id)", From: strings.Join(byName[source].Tables, ", ") + "." + field.Column})
				}
			}
		}
		for _, store := range kind.StoreFields {
			from := strings.Join(byName[store.Source].Tables, ", ")
			for _, signal := range store.Evidence {
				if (signal.Detector == "S5" || signal.Detector == "S6") && signal.Other == kind.Sources[0] && signal.Field != "" {
					from += fmt.Sprintf(" (%s → %s)", signal.Field, signal.Other)
					break
				}
			}
			decision := store.Name + " (store field)"
			entries := shapes(decision, from, store.Evidence, "T2", "T3", "T4", "T5")
			if len(entries) == 0 {
				entries = []PlanSourceEntry{{Decision: decision, From: from}}
			}
			bucket.Entries = append(bucket.Entries, entries...)
		}
		bucket.Entries = append(bucket.Entries, shapes("key reads", "", kind.Evidence, "T1")...)
		bucket.Entries = append(bucket.Entries, shapes("reads across owners", "", kind.Evidence, "T6")...)
		sourceMap.Buckets = append(sourceMap.Buckets, bucket)
	}
	return sourceMap
}

// renderSourceMap writes the source map after part 4.
func renderSourceMap(out *strings.Builder, sourceMap *PlanSourceMap) {
	fmt.Fprintf(out, "## 4b. Source map\n\nWhere each bucket and store field came from, and the statement shapes behind each decision, cut at 160 bytes.\n\n")
	for _, bucket := range sourceMap.Buckets {
		fmt.Fprintf(out, "### %s (tables: %s)\n\n", bucket.Bucket, strings.Join(bucket.Tables, ", "))
		if len(bucket.Entries) == 0 {
			fmt.Fprintf(out, "- no statement in the log reads these tables\n")
		}
		for _, entry := range bucket.Entries {
			text := entry.Decision
			switch {
			case entry.From != "" && entry.Statement != "":
				text += " ← " + entry.From + ": "
			case entry.From != "":
				text += " ← " + entry.From
			case entry.Statement != "":
				text += ": "
			}
			if entry.Statement != "" {
				text += fmt.Sprintf("`%s` %s executions", entry.Statement, planCount(entry.Executions))
			}
			fmt.Fprintf(out, "- %s\n", text)
		}
		fmt.Fprintln(out)
	}
}
