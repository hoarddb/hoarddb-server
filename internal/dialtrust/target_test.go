package dialtrust

import (
	"strings"
	"testing"
)

func TestUnverifiedTargetRefusesRemoteHosts(t *testing.T) {
	remote := []string{
		"mongodb://user:pw@db.example:27017/?tls=true",
		"mongodb://127.0.0.1:27017,db.example:27017",
		"redis://:pw@db.example:6379/0",
		"postgres://u:pw@db.example/app",
		"host=db.example user=u password=pw dbname=app",
		"db.example:27017",
	}
	for _, target := range remote {
		err := UnverifiedTarget("-target", target)
		if err == nil || !strings.Contains(err.Error(), "db.example") || !strings.Contains(err.Error(), "ssh -L") {
			t.Errorf("%q must be refused with the remedy: %v", target, err)
		}
	}
}

func TestUnverifiedTargetAcceptsThisMachine(t *testing.T) {
	local := []string{
		"mongodb://u:pw@localhost:27017/?tls=true",
		"redis://127.0.0.1:6379/0",
		"postgres://u:pw@[::1]:5432/app",
		"host=localhost dbname=app",
		"127.0.0.1:27017",
		"redis://:p%40ss@localhost/0",
		"",
	}
	for _, target := range local {
		if err := UnverifiedTarget("-target", target); err != nil {
			t.Errorf("%q is this machine: %v", target, err)
		}
	}
}

func TestAuditFix41HostGivenInTheQuery(t *testing.T) {
	for _, target := range []string{
		"postgres://u:pw@127.0.0.1:5432/app?sslmode=require&host=db.example",
		"postgres://u:pw@/app?host=127.0.0.1,db.example",
	} {
		if err := UnverifiedTarget("-target", target); err == nil || !strings.Contains(err.Error(), "db.example") {
			t.Errorf("%q dials the host named in the query and must be refused: %v", target, err)
		}
	}
	if err := UnverifiedTarget("-target", "postgres://u:pw@127.0.0.1/app?host=/var/run/postgresql"); err != nil {
		t.Errorf("a socket directory is this machine: %v", err)
	}
}

func TestAuditFix42ChecksOffInTheURI(t *testing.T) {
	for _, uri := range []string{
		"mongodb://db.example/?tls=true&tlsInsecure=true",
		"mongodb://db.example/?tlsAllowInvalidCertificates=TRUE",
	} {
		if !ChecksOffInURI(uri) {
			t.Errorf("%q turns certificate checks off", uri)
		}
	}
	if ChecksOffInURI("mongodb://db.example/?tls=true") {
		t.Error("a plain tls=true verifies the certificate")
	}
}

func TestAuditFix52RemedyNamesThePortOfTheTarget(t *testing.T) {
	cases := []struct{ flag, target, want, notWant string }{
		{"-postgres-dsn", "postgres://u:pw@db.example/app?sslmode=require", "ssh -L 5432:db.example:5432", "27017"},
		{"-mysql-dsn", "db.example:3306", "ssh -L 3306:db.example:3306", "27017"},
		{"-redis-url", "redis://:pw@db.example/0", "ssh -L 6379:db.example:6379", "27017"},
		{"-mongo-uri", "mongodb://u:pw@db.example:27017/", "ssh -L 27017:db.example:27017", "5432"},
		{"-cockroach-dsn", "postgresql://root@db.example:26257/app", "ssh -L 26257:db.example:26257", "27017"},
	}
	for _, tc := range cases {
		err := UnverifiedTarget(tc.flag, tc.target)
		if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), tc.notWant) || !strings.Contains(err.Error(), tc.flag) {
			t.Errorf("%s %q: want %q and not %q in %v", tc.flag, tc.target, tc.want, tc.notWant, err)
		}
		if err != nil && strings.Contains(err.Error(), "pw") {
			t.Errorf("the message must not echo the password: %v", err)
		}
	}
}

// libpq and pgx accept whitespace around "=" and quoted values, so every spelling of a
// remote host must be refused.
func TestAuditFix65KeyValueSpellingsOfARemoteHost(t *testing.T) {
	for _, target := range []string{
		"sslmode=require host = db.example user=app",
		"sslmode=require host= db.example user=app",
		"sslmode=require host =db.example user=app",
		"host='db.example' user=app",
		"host = 'db.example' user=app",
		`host="db.example" user=app`,
		"host='127.0.0.1,db.example' user=app",
		"user=app\thost\t=\tdb.example",
		"user='a b' host=db.example",
		"hostaddr=203.0.113.7 user=app",
		"hostaddr = 203.0.113.7 host=localhost",
	} {
		if err := UnverifiedTarget("-dsn", target); err == nil {
			t.Errorf("%q names a remote host and must be refused", target)
		}
	}
	for _, target := range []string{
		"host = localhost dbname=app",
		"host='127.0.0.1' dbname=app",
		"host = /var/run/postgresql dbname=app",
		"user='host=db.example' host=localhost",
		"password='x host=db.example' host=localhost",
	} {
		if err := UnverifiedTarget("-dsn", target); err != nil {
			t.Errorf("%q is this machine: %v", target, err)
		}
	}
}

// pgx ends the userinfo at the first '@' before any '/', even one inside what looks like
// the query, so the host it dials can differ from the one after the last '@'.
func TestAuditFix67UserinfoEndsAtTheFirstAtSign(t *testing.T) {
	for _, target := range []string{
		"postgres://localhost?sslmode=require&x=@evil.example/db?password=secret",
		"postgresql://localhost?x=@evil.example",
		"postgres://localhost:5432?a=b@evil.example:5433/db",
	} {
		if err := UnverifiedTarget("-postgres-dsn", target); err == nil {
			t.Errorf("%q dials a remote host and must be refused", target)
		}
		if err := PostgresTarget("-postgres-dsn", target); err == nil {
			t.Errorf("%q dials a remote host and must be refused by PostgresTarget", target)
		}
	}
	for _, target := range []string{
		"postgres://app:pw@localhost/db?sslmode=require",
		"postgres://app@127.0.0.1:5432/db",
	} {
		if err := UnverifiedTarget("-postgres-dsn", target); err != nil {
			t.Errorf("%q is this machine: %v", target, err)
		}
	}
}

// A key=value DSN carries sslmode as a keyword, spaced or quoted, and the last one wins in
// pgx and libpq, so PostgresTarget must read it there as well as from a URL query.
func TestPostgresTargetReadsSslmodeFromEverySpelling(t *testing.T) {
	passes := []string{
		"host=db.example.com port=5432 sslmode=verify-full",
		"host=db.example.com sslmode = verify-ca",
		"host=db.example.com sslmode='verify-full' dbname=app",
		"sslmode=verify-full host=db.example.com",
		"host=db.example.com sslmode=require sslmode=verify-full",
		"host=db.example.com sslmode=disable",
		"postgres://u:p@db.example.com:5432/app?sslmode=verify-full",
		"postgres://u:p@db.example.com/app?sslmode=require&sslmode=verify-full",
	}
	for _, dsn := range passes {
		if err := PostgresTarget("-uri", dsn); err != nil {
			t.Errorf("%q verifies the certificate or sends no TLS: %v", dsn, err)
		}
	}
	refused := []string{
		"host=db.example.com sslmode=require",
		"host=db.example.com sslmode=verify-full sslmode=require",
		"host=db.example.com password='sslmode=verify-full'",
		"host=db.example.com",
		"postgres://u:p@db.example.com/app?sslmode=verify-full&sslmode=require",
	}
	for _, dsn := range refused {
		if err := PostgresTarget("-uri", dsn); err == nil {
			t.Errorf("%q leaves the certificate unchecked and must be refused", dsn)
		}
	}
}

// A key=value DSN is not a URL just because a value contains "://"; libpq and pgx still
// dial the host= value, so the guard must read it.
func TestKeyValueDSNWithSchemeInAValueStillNamesItsHost(t *testing.T) {
	for _, target := range []string{
		"host=evil.example password=x://localhost",
		"host=evil.example sslmode=verify-full password=x://localhost",
	} {
		if err := UnverifiedTarget("-dsn", target); err == nil {
			t.Errorf("UnverifiedTarget(%q) = nil, want a refusal of evil.example", target)
		}
	}
	if err := PostgresTarget("-dsn", "host=evil.example password=x://localhost"); err == nil {
		t.Error("PostgresTarget must refuse host=evil.example whatever a value contains")
	}
	if err := UnverifiedTarget("-dsn", "postgres://u@localhost/app?hostaddr=203.0.113.7"); err == nil {
		t.Error("a URL hostaddr names a remote host and must be refused")
	}
}

func TestChecksOffInURICountsInvalidHostnames(t *testing.T) {
	if !ChecksOffInURI("mongodb://db.example/?tlsAllowInvalidHostnames=true") {
		t.Fatal("tlsAllowInvalidHostnames=true turns hostname verification off and must count as checks off")
	}
}

// TestUnreadableQueryDoesNotHideTheTarget: a query with one bad percent escape must be
// refused, because a driver that tolerates it would still dial the host= value after it.
func TestUnreadableQueryDoesNotHideTheTarget(t *testing.T) {
	for _, target := range []string{
		"postgres://u@localhost/db?x=%zz&host=evil.example",
		"postgres://u@localhost/db?x=%zz&hostaddr=evil.example",
	} {
		if err := UnverifiedTarget("-dsn", target); err == nil {
			t.Errorf("UnverifiedTarget(%q) = nil, want a refusal", target)
		}
	}
	err := UnverifiedTarget("-dsn", "postgres://u@localhost/db?x=%zz&host=evil.example")
	if err == nil {
		t.Fatal("want a refusal for an unreadable query string")
	}
	text := err.Error()
	if strings.Contains(text, "(unreadable") || strings.Contains(text, "ssh -L") {
		t.Errorf("refusal names a placeholder or an unusable tunnel command: %s", text)
	}
	for _, want := range []string{"-dsn", "query string", "host part"} {
		if !strings.Contains(text, want) {
			t.Errorf("refusal %q does not contain %q", text, want)
		}
	}
	if !ChecksOffInURI("mongodb://db.example/?x=%zz&tlsInsecure=true") {
		t.Error("ChecksOffInURI hid tlsInsecure behind an unreadable query")
	}
}
