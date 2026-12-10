package cli

import "fmt"

// planUnavailable is one capability the plan cannot suggest yet. Every sentence the plan prints
// that says "not available yet" comes from here, and TestPlanUnavailableMatchesTheGrammar runs
// Probe through the shell's own parse-and-run path so the sentence cannot outlive the refusal.
type planUnavailable struct {
	// ID is the stable key the plan code looks the entry up by.
	ID string
	// Name is how the plan words the capability in its own sentences.
	Name string
	// MarkDetail is the text after "-- not available yet: " in a statement mark; empty when the
	// plan prints no mark for it.
	MarkDetail string
	// Setup are the statements run before Probe, in a fresh database named app.
	Setup []string
	// Probe is an HQL statement that uses the capability.
	Probe string
}

const (
	planUnavailableIndex  = "index"
	planUnavailableUnique = "unique"
)

// planUnavailableTable is the one list of what the plan says hoardDB cannot do yet. When the
// drift test fails, update cli/plan*, the user guide's plan page and the plan-question
// step of the agent workflow, then remove the entry.
var planUnavailableTable = []planUnavailable{
	{
		ID: planUnavailableIndex, Name: "indexes", MarkDetail: "index %s.%s (list filters scan)",
		Probe: "create bucket Comment { AuthorID string, index ByAuthor (AuthorID) }",
	},
	{
		ID: planUnavailableUnique, Name: "unique", MarkDetail: "unique %s (a unique field cannot be declared at create)",
		Probe: "create bucket Account { Email string unique }",
	},
}

// planUnavailableEntry returns the entry for id; the zero value means the table lacks it, which
// the table test rules out for every id the plan code uses.
func planUnavailableEntry(id string) planUnavailable {
	for _, entry := range planUnavailableTable {
		if entry.ID == id {
			return entry
		}
	}
	return planUnavailable{}
}

// Pending words the capability as a cost or reduction cell: "indexes (not available yet)".
func (e planUnavailable) Pending() string { return e.Name + " (not available yet)" }

// Sentence words it inside a running sentence: "indexes are not available yet".
func (e planUnavailable) Sentence() string { return e.Name + " are not available yet" }

// Mark renders the "-- not available yet: ..." note under a statement.
func (e planUnavailable) Mark(args ...any) string {
	return "-- not available yet: " + fmt.Sprintf(e.MarkDetail, args...)
}
