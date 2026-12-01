package cli

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// realLogWorkload is what the application does while the log is on: two
// newest-last comment reads, a key read, and a transaction of two writes to two
// tables, run three times. The literals carry a string the plan must never print.
const realLogWorkload = `SELECT * FROM comments WHERE post_id = 10 ORDER BY created_at ASC LIMIT 20;
SELECT * FROM comments WHERE post_id = 11 ORDER BY created_at ASC LIMIT 20;
SELECT * FROM posts WHERE id = 10;
BEGIN; INSERT INTO comments (post_id, body) VALUES (10, 'canary-neil says hi'); UPDATE posts SET title = 'canary-neil title' WHERE id = 10; COMMIT;
BEGIN; INSERT INTO comments (post_id, body) VALUES (10, 'canary-neil says hi'); UPDATE posts SET title = 'canary-neil title' WHERE id = 10; COMMIT;
BEGIN; INSERT INTO comments (post_id, body) VALUES (10, 'canary-neil says hi'); UPDATE posts SET title = 'canary-neil title' WHERE id = 10; COMMIT;
`

const realLogMySQLSchema = "CREATE TABLE users (id int PRIMARY KEY, name varchar(40));\n" +
	"CREATE TABLE posts (id int PRIMARY KEY, author_id int, title varchar(100), FOREIGN KEY (author_id) REFERENCES users (id));\n" +
	"CREATE TABLE comments (id int AUTO_INCREMENT PRIMARY KEY, post_id int, body text, created_at datetime DEFAULT CURRENT_TIMESTAMP, FOREIGN KEY (post_id) REFERENCES posts (id));\n" +
	"INSERT INTO users VALUES (1, 'canary-neil'); INSERT INTO posts VALUES (10, 1, 'first'), (11, 1, 'second');\n"

const realLogPostgresSchema = "CREATE TABLE users (id integer PRIMARY KEY, name varchar(40));\n" +
	"CREATE TABLE posts (id integer PRIMARY KEY, author_id integer REFERENCES users (id), title varchar(100));\n" +
	"CREATE TABLE comments (id serial PRIMARY KEY, post_id integer REFERENCES posts (id), body text, created_at timestamptz DEFAULT now());\n" +
	"INSERT INTO users VALUES (1, 'canary-neil'); INSERT INTO posts VALUES (10, 1, 'first'), (11, 1, 'second');\n"

// TestPlanSQLReadsRealDatabaseLogs makes a real MySQL 8.4 write its general log,
// its slow log with long_query_time = 0 and its digest table, and a real
// PostgreSQL 16 write its text log and pg_stat_statements, with the commands the
// plan prints, and checks that the reader accepts each and finds the same
// application in it: the comments are a store field, the two-table transaction
// fails rule 5 where connections are visible, and no literal is printed.
//
// It starts two containers, so it runs only when PLAN_SQL_REAL_DB is set and
// docker is installed.
func TestPlanSQLReadsRealDatabaseLogs(t *testing.T) {
	if os.Getenv("PLAN_SQL_REAL_DB") == "" {
		t.Skip("set PLAN_SQL_REAL_DB=1 (with docker installed) to read the logs of mysql:8.4 and postgres:16")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("PLAN_SQL_REAL_DB is set but docker is not installed: the real-database test cannot run")
	}
	t.Run("mysql", func(t *testing.T) {
		database := startRealMySQL(t)
		database.t = t
		// The image starts a temporary server on a socket to set itself up and
		// then the real one on port 3306; wait for the real one.
		waitForDatabase(t, "the mysql server on port 3306", func() error {
			if log := postgresContainerLog(t, database.container); !strings.Contains(log, "port: 3306") {
				return os.ErrNotExist
			}
			return nil
		})
		mustRun := func(stdin, command string) string {
			out, err := database.run(stdin, command)
			if err != nil {
				t.Fatalf("%s: %v", command, err)
			}
			return out
		}
		mustRun(realLogMySQLSchema, "mysql -uroot app")
		mustRun("", `mysql -uroot -e "SET GLOBAL general_log_file = '/var/lib/mysql/general.log'; SET GLOBAL general_log = ON; SET GLOBAL slow_query_log_file = '/var/lib/mysql/slow.log'; SET GLOBAL long_query_time = 0; SET GLOBAL slow_query_log = ON"`)
		mustRun(realLogWorkload, "mysql -uroot app")
		mustRun("", `mysql -uroot -e "SET GLOBAL general_log = OFF; SET GLOBAL slow_query_log = OFF"`)
		schema := mustRun("", "mysqldump --no-data -uroot app")
		digestCommand := strings.TrimSuffix(strings.ReplaceAll(planDigestSQL, "<db>", "-uroot app"), " > digest.tsv")
		logs := map[string]string{
			"general": mustRun("", "cat /var/lib/mysql/general.log"),
			"slow":    mustRun("", "cat /var/lib/mysql/slow.log"),
			"digest":  mustRun("", digestCommand),
		}
		checkRealLogs(t, "schema.sql", schema, logs, map[string]string{
			"general": "query log (MySQL general log)", "slow": "query log (MySQL slow log)", "digest": "query log (MySQL digest export)"},
			[]string{"general", "slow"})
	})
	t.Run("postgres", func(t *testing.T) {
		database := startRealPostgres(t, "-c", "shared_preload_libraries=pg_stat_statements")
		database.t = t
		mustRun := func(stdin, command string) string {
			out, err := database.run(stdin, command)
			if err != nil {
				t.Fatalf("%s: %v", command, err)
			}
			return out
		}
		mustRun(realLogPostgresSchema+"CREATE EXTENSION pg_stat_statements;\n", "psql -U postgres app -v ON_ERROR_STOP=1")
		mustRun("", `psql -U postgres app -c "ALTER SYSTEM SET log_min_duration_statement = 0" -c "SELECT pg_reload_conf()"`)
		mustRun(realLogWorkload, "psql -U postgres app -v ON_ERROR_STOP=1")
		schema := mustRun("", "pg_dump --schema-only -U postgres app")
		mustRun("", `cd /tmp && psql -U postgres app -c '`+planPGSSCopy+`'`)
		logs := map[string]string{"text": postgresContainerLog(t, database.container), "stats": mustRun("", "cat /tmp/pgss.csv")}
		checkRealLogs(t, "schema.sql", schema, logs, map[string]string{
			"text": "query log (PostgreSQL text log)", "stats": "query log (pg_stat_statements export)"}, []string{"text"})
	})
}

// postgresContainerLog returns what the server wrote to its standard error.
func postgresContainerLog(t *testing.T, container string) string {
	t.Helper()
	out, err := exec.Command("docker", "logs", container).CombinedOutput()
	if err != nil {
		t.Fatalf("docker logs %s: %v\n%s", container, err, out)
	}
	return string(out)
}

// checkRealLogs plans the schema against each captured log and checks the plan.
// withSessions names the logs that carry connection ids.
func checkRealLogs(t *testing.T, schemaName, schema string, logs, notes map[string]string, withSessions []string) {
	t.Helper()
	dir := t.TempDir()
	schemaPath := filepath.Join(dir, schemaName)
	if err := os.WriteFile(schemaPath, []byte(schema), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, text := range logs {
		t.Run(name, func(t *testing.T) {
			logPath := filepath.Join(dir, name+".log")
			if err := os.WriteFile(logPath, []byte(text), 0o600); err != nil {
				t.Fatal(err)
			}
			code, plan, stderr := planSQLRun(t, schemaPath, "--log", logPath, "--no-input", "--out", "-")
			if code != ExitOK {
				t.Fatalf("exit %d: the reader does not accept a real %s log\n%s\n--- log head ---\n%.600s", code, name, stderr, text)
			}
			for _, want := range []string{notes[name], "Comments is a store field"} {
				if !strings.Contains(plan, want) {
					t.Errorf("the plan lacks %q:\n%s", want, plan)
				}
			}
			if strings.Contains(plan, "canary-neil") {
				t.Errorf("the plan prints a literal from the log")
			}
			sessions := false
			for _, with := range withSessions {
				sessions = sessions || with == name
			}
			if sessions && !strings.Contains(plan, "| 5 | atomic multi-entity writes | F |") {
				t.Errorf("the transaction of two writes to two tables did not fail rule 5, so the connections were not read:\n%s", plan)
			}
			if !sessions && !strings.Contains(plan, "no sessions: rule 5 not decided") {
				t.Errorf("a log with no connections must say rule 5 is not decided")
			}
		})
	}
}
