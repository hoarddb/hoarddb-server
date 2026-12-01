package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// realDatabase is a database server in a container that the test starts, with
// the commands that load a schema, dump it and run a printed export.
type realDatabase struct {
	t         *testing.T
	container string
	dialect   sqlDialect
	// connect replaces <db> in a printed command.
	connect string
	env     []string
}

// TestPlanSQLExportsRunAgainstRealDatabases runs the printed export commands
// against a real MySQL 8.4 and a real PostgreSQL 16, and the printed load lines
// on what they wrote. The other export tests check text; this one checks what
// the databases do with it: a column named user, a reserved table name, a
// schema-qualified table, decimals, uuids, money, Unicode, NULL, quotes,
// backslashes, newlines, numbered tables whose ids overlap, and a link table.
//
// It starts two containers, so it runs only when PLAN_SQL_REAL_DB is set and
// docker is installed; otherwise it says why it did not run.
func TestPlanSQLExportsRunAgainstRealDatabases(t *testing.T) {
	if os.Getenv("PLAN_SQL_REAL_DB") == "" {
		t.Skip("set PLAN_SQL_REAL_DB=1 (with docker installed) to run the printed export commands against mysql:8.4 and postgres:16")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("PLAN_SQL_REAL_DB is set but docker is not installed: the real-database test cannot run")
	}
	for _, database := range []*realDatabase{startRealMySQL(t), startRealPostgres(t)} {
		t.Run(string(database.dialect), func(t *testing.T) {
			database.t = t
			runRealDatabaseCase(t, database)
		})
	}
}

func runDocker(t *testing.T, stdin string, args ...string) (string, error) {
	t.Helper()
	command := exec.Command("docker", args...)
	command.Stdin = strings.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	if err := command.Run(); err != nil {
		return stdout.String(), fmt.Errorf("docker %s: %w\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return stdout.String(), nil
}

func startContainer(t *testing.T, name string, args ...string) {
	t.Helper()
	if _, err := runDocker(t, "", append([]string{"run", "-d", "--name", name}, args...)...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = runDocker(t, "", "rm", "-f", name) })
}

func waitForDatabase(t *testing.T, what string, ready func() error) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	var last error
	for time.Now().Before(deadline) {
		if last = ready(); last == nil {
			return
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("%s did not become ready: %v", what, last)
}

func startRealMySQL(t *testing.T) *realDatabase {
	name := fmt.Sprintf("plan-sql-mysql-%d", os.Getpid())
	startContainer(t, name, "-e", "MYSQL_ROOT_PASSWORD=pw", "-e", "MYSQL_DATABASE=app", "mysql:8.4")
	database := &realDatabase{t: t, container: name, dialect: sqlMySQL, connect: "-uroot app", env: []string{"MYSQL_PWD=pw"}}
	waitForDatabase(t, "mysql", func() error {
		_, err := database.run("", "mysql -uroot app -e 'select 1'")
		return err
	})
	return database
}

func startRealPostgres(t *testing.T, serverArgs ...string) *realDatabase {
	name := fmt.Sprintf("plan-sql-postgres-%d", os.Getpid())
	startContainer(t, name, append([]string{"-e", "POSTGRES_PASSWORD=pw", "-e", "POSTGRES_DB=app", "postgres:16"}, serverArgs...)...)
	database := &realDatabase{t: t, container: name, dialect: sqlPostgres, connect: "-U postgres app"}
	waitForDatabase(t, "postgres", func() error {
		_, err := database.run("", "psql -U postgres app -c 'select 1'")
		return err
	})
	return database
}

// run executes a shell command in the container with the database's environment.
func (database *realDatabase) run(stdin, command string) (string, error) {
	args := []string{"exec", "-i"}
	for _, setting := range database.env {
		args = append(args, "-e", setting)
	}
	return runDocker(database.t, stdin, append(args, database.container, "sh", "-c", command)...)
}

// realMySQLSchema and realPostgresSchema hold the review's cases. Every table
// has a row with NULLs, quotes, a backslash, a newline and non-ASCII text.
const realMySQLSchema = "CREATE TABLE `groups` (`id` int NOT NULL AUTO_INCREMENT, `user` varchar(40), `order` int, `note` text, `price` decimal(10,2), `born` datetime(3), `flag` tinyint(1), `maybe` varchar(10), PRIMARY KEY (`id`)) DEFAULT CHARSET=utf8mb4;\n" +
	"INSERT INTO `groups` (`user`,`order`,`note`,`price`,`born`,`flag`,`maybe`) VALUES ('alice',1,'héllo ☃ \"q\" \\\\ back\\nline',12.50,'2026-01-02 03:04:05.678',1,NULL),('bob',2,'plain',0.10,NULL,0,'x');\n" +
	"CREATE TABLE `views_001` (`id` int NOT NULL, `n` int, PRIMARY KEY (`id`));\nCREATE TABLE `views_002` (`id` int NOT NULL, `n` int, PRIMARY KEY (`id`));\n" +
	"INSERT INTO `views_001` VALUES (1,10); INSERT INTO `views_002` VALUES (1,20);\n" +
	"CREATE TABLE `tags` (`id` int NOT NULL, PRIMARY KEY (`id`));\nCREATE TABLE `links` (`group_id` int NOT NULL, `tag_id` int NOT NULL, PRIMARY KEY (`group_id`,`tag_id`));\n" +
	"INSERT INTO `tags` VALUES (7); INSERT INTO `links` VALUES (1,7);\n"

const realPostgresSchema = "CREATE SCHEMA other;\n" +
	"CREATE TABLE public.groups (id integer PRIMARY KEY, \"user\" varchar(40), \"order\" integer, note text, price numeric(10,2), cash money, ref uuid, born timestamptz, flag boolean, maybe varchar(10));\n" +
	"INSERT INTO public.groups VALUES (1,'alice',1,E'héllo ☃ \"q\" \\\\ back\\nline',12.50,'$3.25','11111111-2222-3333-4444-555555555555','2026-01-02 03:04:05.678+00',true,NULL),(2,'bob',2,'plain',0.10,NULL,NULL,'infinity',false,'x');\n" +
	"CREATE TABLE other.things (id integer PRIMARY KEY, label text);\nINSERT INTO other.things VALUES (1,'in other');\n" +
	"CREATE TABLE public.views_001 (id integer PRIMARY KEY, n integer);\nCREATE TABLE public.views_002 (id integer PRIMARY KEY, n integer);\n" +
	"INSERT INTO public.views_001 VALUES (1,10); INSERT INTO public.views_002 VALUES (1,20);\n" +
	"CREATE TABLE public.tags (id integer PRIMARY KEY);\nCREATE TABLE public.links (group_id integer NOT NULL, tag_id integer NOT NULL, PRIMARY KEY (group_id, tag_id));\n" +
	"INSERT INTO public.tags VALUES (7); INSERT INTO public.links VALUES (1,7);\n"

func runRealDatabaseCase(t *testing.T, database *realDatabase) {
	var load, dump string
	if database.dialect == sqlMySQL {
		load, dump = "mysql --default-character-set=utf8mb4 -uroot app", "mysqldump --no-data -uroot app"
		if _, err := database.run(realMySQLSchema, load); err != nil {
			t.Fatal(err)
		}
	} else {
		load, dump = "psql -U postgres app -v ON_ERROR_STOP=1", "pg_dump --schema-only -U postgres app"
		if _, err := database.run(realPostgresSchema, load); err != nil {
			t.Fatal(err)
		}
	}
	schema, err := database.run("", dump)
	if err != nil {
		t.Fatal(err)
	}
	code, plan, stderr := planSQLText(t, "real.sql", schema, "--dialect", string(database.dialect))
	if code != ExitOK {
		t.Fatalf("plan: exit %d\n%s", code, stderr)
	}

	address, client := newRingDriverHost(t)
	session := NewRingSession(NewRingAPI(client, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for _, statement := range append([]string{"create database app", "use app"}, planPrimaryStatements(plan)...) {
		if _, err := session.Execute(ctx, statement); err != nil {
			t.Fatalf("the plan's own statement fails: %s\n%v", statement, err)
		}
	}

	dir := t.TempDir()
	commands := regexp.MustCompile(`(?m)^((?:mysql|PGTZ=UTC) .*) <db> (>+) (\S+)$`).FindAllStringSubmatch(plan, -1)
	if len(commands) == 0 {
		t.Fatalf("the plan prints no export command:\n%s", plan)
	}
	for _, command := range commands {
		out, err := database.run("", command[1]+" "+database.connect)
		if err != nil {
			t.Fatalf("the printed export fails: %s\n%v", command[1], err)
		}
		flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
		if command[2] == ">>" {
			flags = os.O_CREATE | os.O_WRONLY | os.O_APPEND
		}
		file, err := os.OpenFile(filepath.Join(dir, command[3]), flags, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteString(out); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}
	checkRealExports(t, database.dialect, dir)

	loads := regexp.MustCompile("`hoarddb ingest ([^`<]+)`").FindAllStringSubmatch(plan, -1)
	if len(loads) == 0 {
		t.Fatalf("the plan prints no load line:\n%s", plan)
	}
	for _, loadLine := range loads {
		args := strings.Fields(loadLine[1])
		args[0] = filepath.Join(dir, args[0])
		if code, _, errText := ingestOnHost(t, address, args...); code != ExitOK {
			t.Fatalf("the printed load line fails: hoarddb ingest %s\nexit %d\n%s", loadLine[1], code, errText)
		}
	}
}

// exportedRows reads a JSON Lines file the export wrote.
func exportedRows(t *testing.T, dir, name string) []map[string]any {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("the export wrote no %s: %v", name, err)
	}
	var rows []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(content)), "\n") {
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("%s holds a line that is not JSON: %q (%v)", name, line, err)
		}
		rows = append(rows, row)
	}
	return rows
}

// checkRealExports compares what the databases wrote with what was stored.
func checkRealExports(t *testing.T, dialect sqlDialect, dir string) {
	rows := exportedRows(t, dir, "groups.jsonl")
	if len(rows) != 2 {
		t.Fatalf("groups.jsonl has %d rows, want 2", len(rows))
	}
	alice := rows[0]
	if alice["user"] != "alice" {
		t.Errorf("the user column exported as %v, want alice (a bare user is the current role in PostgreSQL)", alice["user"])
	}
	if alice["note"] != "héllo ☃ \"q\" \\ back\nline" {
		t.Errorf("the note exported as %q: Unicode, quotes, a backslash and a newline must survive", alice["note"])
	}
	if got, _ := alice["price"].(map[string]any); got["$numberDecimal"] != "12.50" {
		t.Errorf("the decimal exported as %v, want {$numberDecimal: 12.50}", alice["price"])
	}
	if got, _ := alice["born"].(map[string]any); got["$date"] != "2026-01-02T03:04:05.678000Z" && got["$date"] != "2026-01-02T03:04:05.678Z" {
		t.Errorf("the date exported as %v, want 2026-01-02T03:04:05.678 with its fraction", alice["born"])
	}
	if alice["flag"] != true || alice["maybe"] != nil {
		t.Errorf("the boolean and the NULL exported as %v and %v, want true and null", alice["flag"], alice["maybe"])
	}
	if rows[1]["born"] != nil {
		t.Errorf("a NULL or infinite date exported as %v, want null", rows[1]["born"])
	}
	if dialect == sqlPostgres {
		if got, _ := alice["cash"].(map[string]any); got["$numberDecimal"] != "3.25" {
			t.Errorf("the money column exported as %v, want {$numberDecimal: 3.25}", alice["cash"])
		}
		if got, _ := alice["ref"].(map[string]any); got["$uuid"] != "11111111-2222-3333-4444-555555555555" {
			t.Errorf("the uuid exported as %v, want {$uuid: ...}", alice["ref"])
		}
		if things := exportedRows(t, dir, "things.jsonl"); len(things) != 1 || things[0]["label"] != "in other" {
			t.Errorf("the table in schema other exported as %v", things)
		}
	}
	views := exportedRows(t, dir, "views.jsonl")
	if len(views) != 2 || views[0]["_id"] == views[1]["_id"] {
		t.Errorf("the numbered tables exported %v: their ids overlap, so _id must carry the table", views)
	}
	links := exportedRows(t, dir, "links.jsonl")
	if len(links) != 1 || links[0]["_id"] != "1:7" {
		t.Errorf("the link table exported %v, want _id 1:7", links)
	}
}
