package cli

import (
	"fmt"
	"slices"
	"strings"
)

// PlanExport is one bucket's way of loading its rows: the commands that make
// the JSON Lines file its load line ingests, and what the commands leave out.
type PlanExport struct {
	Bucket   string   `json:"bucket"`
	Commands []string `json:"commands,omitempty"`
	Notes    []string `json:"notes,omitempty"`
}

// planSQLKeySeparator joins the columns of a composite key into one text _id.
const planSQLKeySeparator = ":"

// planSQLExports writes, per bucket, the command that exports its table as
// JSON Lines with the key as _id and the columns under the field names the
// create statement declares (spec section 7). The load lines come from
// Plan.Load, which also says which store fields ingest cannot load.
func planSQLExports(model *PlanModel, kinds []PlanKind) []PlanExport {
	var exports []PlanExport
	for _, kind := range kinds {
		source, ok := planFindKind(model, kind.Sources[0])
		if !ok || len(source.Tables) == 0 {
			continue
		}
		export := PlanExport{Bucket: kind.Name}
		keyColumns := planSQLKeyColumns(source)
		if len(keyColumns) == 0 || len(source.Files) == 0 {
			export.Notes = append(export.Notes, fmt.Sprintf("%s has no key column (see the notes under Inputs): export it by hand, writing a text _id that is unique per row", kind.Name))
			exports = append(exports, export)
			continue
		}
		var columns []planSQLExportColumn
		for _, field := range kind.Fields {
			if field.Type == "binary" {
				export.Notes = append(export.Notes, fmt.Sprintf("%s.%s is binary and is not exported: neither database writes bytes as JSON in a form ingest reads, so add it from your application", kind.Name, planSafeName(field.Name)))
				continue
			}
			columns = append(columns, planSQLExportColumn{alias: planSafeName(field.Name), column: field.Source, kind: field.Type})
		}
		if model.Dialect == string(sqlPostgres) && slices.ContainsFunc(columns, func(column planSQLExportColumn) bool { return column.kind == "datetime" }) {
			export.Notes = append(export.Notes, fmt.Sprintf("%s: dates of infinity are exported as null, since ingest cannot read them", kind.Name))
		}
		grouped := len(source.Tables) > 1
		for index, table := range source.Tables {
			export.Commands = append(export.Commands, planSQLExportCommand(planSQLExportRequest{
				Dialect: model.Dialect, Table: table, Key: keyColumns, PrefixKey: grouped,
				Columns: columns, File: source.Files[0], Append: index > 0,
			}))
		}
		if grouped {
			export.Notes = append(export.Notes, fmt.Sprintf("%s reads %d tables whose keys overlap, so each _id is written as <table>%s<key>", kind.Name, len(source.Tables), planSQLKeySeparator))
		}
		if len(keyColumns) > 1 {
			export.Notes = append(export.Notes, fmt.Sprintf("%s has a composite key, so _id is its columns (%s) joined with %q: check that none of them can hold that character", kind.Name, strings.Join(keyColumns, ", "), planSQLKeySeparator))
		}
		exports = append(exports, export)
	}
	return exports
}

// planSQLKeyColumns is the table column that became _id, or the columns of a
// composite key that the export joins into one.
func planSQLKeyColumns(kind ModelKind) []string {
	for _, field := range kind.Fields {
		if field.Name == "_id" {
			if field.Column != "" {
				return []string{field.Column}
			}
			return []string{field.Name}
		}
	}
	return kind.KeyColumns
}

// planSQLExportColumn is one column of an export: the name it is written
// under, the table column, and the declared type, which decides how a value
// must be written for ingest to accept it.
type planSQLExportColumn struct{ alias, column, kind string }

// planSQLExportRequest is everything one export command is built from.
type planSQLExportRequest struct {
	Dialect string
	// Table is name, or schema.name for a PostgreSQL table outside the default schema.
	Table string
	// Key is the column that is _id, or the columns joined into it.
	Key []string
	// PrefixKey writes _id as <table>:<key>, for tables grouped into one kind.
	PrefixKey bool
	Columns   []planSQLExportColumn
	File      string
	Append    bool
}

// planSQLExportCommand is one shell command. The SQL sits inside double
// quotes, so characters the shell reads there are escaped. Every identifier is
// quoted, since a column can be named after a reserved word. Dates, decimals
// and uuids are written as the extended JSON ingest reads, because it refuses
// a string or a number where the bucket declares those types; dates are UTC.
func planSQLExportCommand(req planSQLExportRequest) string {
	redirect := ">"
	if req.Append {
		redirect = ">>"
	}
	if req.Dialect == string(sqlPostgres) {
		return fmt.Sprintf("PGTZ=UTC PGCLIENTENCODING=UTF8 psql -At -c \"%s\" <db> %s %s", planShellQuote(planSQLPostgresStatement(req)), redirect, req.File)
	}
	return fmt.Sprintf("mysql --default-character-set=utf8mb4 -B -N -r -e \"%s\" <db> %s %s", planShellQuote(planSQLMySQLStatement(req)), redirect, req.File)
}

func planSQLMySQLStatement(req planSQLExportRequest) string {
	quoted := make([]string, len(req.Key))
	for index, column := range req.Key {
		quoted[index] = planSQLIdentifier(sqlMySQL, column)
	}
	idParts := quoted
	if req.PrefixKey {
		idParts = append([]string{"'" + strings.ReplaceAll(req.Table, "'", "''") + "'"}, quoted...)
	}
	identity := idParts[0]
	if len(idParts) > 1 {
		identity = fmt.Sprintf("CONCAT_WS('%s', %s)", planSQLKeySeparator, strings.Join(idParts, ", "))
	}
	pairs := []string{"'_id', " + identity}
	for _, column := range req.Columns {
		name := planSQLIdentifier(sqlMySQL, column.column)
		expression := name
		switch column.kind {
		case "datetime":
			expression = fmt.Sprintf("IF(%s IS NULL, NULL, JSON_OBJECT('$date', DATE_FORMAT(%s, '%%Y-%%m-%%dT%%H:%%i:%%s.%%fZ')))", name, name)
		case "bool":
			expression = fmt.Sprintf("IF(%s IS NULL, NULL, IF(%s, CAST('true' AS JSON), CAST('false' AS JSON)))", name, name)
		case "decimal":
			expression = fmt.Sprintf("IF(%s IS NULL, NULL, JSON_OBJECT('$numberDecimal', CAST(%s AS CHAR)))", name, name)
		case "uuid":
			expression = fmt.Sprintf("IF(%s IS NULL, NULL, JSON_OBJECT('$uuid', CAST(%s AS CHAR)))", name, name)
		}
		pairs = append(pairs, fmt.Sprintf("'%s', %s", column.alias, expression))
	}
	return fmt.Sprintf("SET time_zone = '+00:00'; SELECT JSON_OBJECT(%s) FROM %s", strings.Join(pairs, ", "), planSQLIdentifier(sqlMySQL, req.Table))
}

func planSQLPostgresStatement(req planSQLExportRequest) string {
	quoted := make([]string, len(req.Key))
	for index, column := range req.Key {
		quoted[index] = planSQLIdentifier(sqlPostgres, column)
	}
	idParts := quoted
	if req.PrefixKey {
		idParts = append([]string{"'" + strings.ReplaceAll(req.Table, "'", "''") + "'"}, quoted...)
	}
	identity := idParts[0]
	if len(idParts) > 1 {
		identity = fmt.Sprintf("concat_ws('%s', %s)", planSQLKeySeparator, strings.Join(idParts, ", "))
	}
	selected := []string{fmt.Sprintf("%s AS \"_id\"", identity)}
	for _, column := range req.Columns {
		name := planSQLIdentifier(sqlPostgres, column.column)
		expression := name
		switch column.kind {
		case "datetime":
			expression = fmt.Sprintf(`CASE WHEN %s IS NULL OR NOT isfinite(%s::timestamptz) THEN NULL ELSE json_build_object('$date', to_char(%s::timestamptz AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')) END`, name, name, name)
		case "decimal":
			expression = fmt.Sprintf(`CASE WHEN %s IS NULL THEN NULL ELSE json_build_object('$numberDecimal', %s::numeric::text) END`, name, name)
		case "uuid":
			expression = fmt.Sprintf(`CASE WHEN %s IS NULL THEN NULL ELSE json_build_object('$uuid', %s::text) END`, name, name)
		}
		selected = append(selected, fmt.Sprintf("%s AS \"%s\"", expression, column.alias))
	}
	return fmt.Sprintf("SELECT row_to_json(x) FROM (SELECT %s FROM %s) x", strings.Join(selected, ", "), planSQLTable(req.Table))
}

// planSQLTable quotes a PostgreSQL table, keeping its schema when it has one.
func planSQLTable(table string) string {
	if schema, name, qualified := strings.Cut(table, "."); qualified {
		return planSQLIdentifier(sqlPostgres, schema) + "." + planSQLIdentifier(sqlPostgres, name)
	}
	return planSQLIdentifier(sqlPostgres, table)
}

// planSQLIdentifier quotes every name, in either dialect, doubling a quote
// character inside it: a bare name can be a reserved word, and PostgreSQL
// reads a bare user as the current role.
func planSQLIdentifier(dialect sqlDialect, name string) string {
	if dialect == sqlPostgres {
		return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	}
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// planShellQuote escapes what a POSIX shell reads inside double quotes.
func planShellQuote(text string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "$", `\$`, "`", "\\`").Replace(text)
}
