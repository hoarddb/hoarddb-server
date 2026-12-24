package dialtrust

import (
	"fmt"
	"net"
	"net/url"
	"strings"
)

// UnverifiedTarget refuses a connection string (URL, mongodb:// URI, key=value
// DSN or host:port) whose host is not this machine. It is for a tool that
// dials with certificate checks off, where any host that answers would receive
// the credentials in the string. flag is the tool's own flag name, quoted in the
// message.
func UnverifiedTarget(flag, target string) error {
	for _, host := range targetHosts(target) {
		if host == "" || host == "localhost" || strings.HasPrefix(host, "/") {
			continue
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			continue
		}
		if host == unreadableQuery {
			return fmt.Errorf("the query string of the %s value cannot be read, so it may hide the host this tool would dial; this tool connects without checking the server's certificate. Correct the query string (a stray %% must be %%25), or give the host in the host part of the value, before the '?'", flag)
		}
		port := targetPort(target, host)
		return fmt.Errorf("%s names %s, which is not this machine; this tool connects without checking the server's certificate, so it would send your credentials to whoever answers. Reach the server through a tunnel with 'ssh -L %s:%s:%s <jump-host>', then run again with the same %s value naming 127.0.0.1 in place of %s", flag, host, port, host, port, flag, host)
	}
	return nil
}

// unreadableQuery stands in for a query string url.ParseQuery rejects. It is not a host name and
// is never shown to the operator or put in a command.
const unreadableQuery = "\x00unreadable query"

// targetPort is the port a connection string names for host, else the default port of its
// scheme or driver, else a placeholder the operator fills in.
func targetPort(target, host string) string {
	if _, after, found := strings.Cut(target, host+":"); found {
		digits := after
		if end := strings.IndexFunc(after, func(r rune) bool { return r < '0' || r > '9' }); end >= 0 {
			digits = after[:end]
		}
		if digits != "" {
			return digits
		}
	}
	scheme := ""
	if hasURLScheme(target) {
		scheme, _, _ = strings.Cut(target, "://")
	}
	switch strings.ToLower(scheme) {
	case "mongodb", "mongodb+srv":
		return "27017"
	case "redis", "rediss":
		return "6379"
	case "postgres", "postgresql":
		return "5432"
	}
	if strings.Contains(target, "=") && !hasURLScheme(target) {
		return "5432"
	}
	return "<port>"
}

// targetHosts lists the host names a connection string points at.
func targetHosts(target string) []string {
	target = strings.TrimSpace(target)
	var raw []string
	switch {
	case hasURLScheme(target):
		rest := target[strings.Index(target, "://")+3:]
		// The driver dials the host= query value in place of the authority, so both count.
		if q := strings.Index(rest, "?"); q >= 0 {
			query, err := url.ParseQuery(rest[q+1:])
			if err != nil {
				// Never skip a query we cannot read: it may hold the host the driver dials.
				raw = append(raw, unreadableQuery)
			}
			for _, key := range []string{"host", "hostaddr"} {
				for _, value := range query[key] {
					raw = append(raw, strings.Split(value, ",")...)
				}
			}
		}
		// Drivers disagree on where the userinfo ends: MongoDB and Redis take the last '@' of
		// the authority, pgx and libpq the first '@' before any '/', even inside the query.
		// Both readings count, so a host hidden by either one is still refused.
		raw = append(raw, strings.Split(authorityAfterLastAt(rest), ",")...)
		raw = append(raw, strings.Split(authorityAfterFirstAt(rest), ",")...)
	case strings.Contains(target, "="):
		for _, pair := range keyValuePairs(target) {
			if pair.key == "host" || pair.key == "hostaddr" {
				raw = append(raw, strings.Split(pair.value, ",")...)
			}
		}
	default:
		raw = strings.Split(target, ",")
	}
	hosts := make([]string, 0, len(raw))
	for _, entry := range raw {
		entry = strings.TrimSpace(entry)
		if host, _, err := net.SplitHostPort(entry); err == nil {
			entry = host
		}
		hosts = append(hosts, strings.Trim(entry, "[]"))
	}
	return hosts
}

// hasURLScheme reports whether the string starts with scheme:// the way libpq, pgx and the
// MongoDB and Redis drivers decide a string is a URL. A "://" inside a key=value value does not
// make a DSN a URL, so it cannot hide that DSN's host= from the guard.
func hasURLScheme(target string) bool {
	scheme, _, found := strings.Cut(target, "://")
	if !found || scheme == "" {
		return false
	}
	for i, r := range scheme {
		letter := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		if !letter && (i == 0 || (r < '0' || r > '9') && r != '+' && r != '-' && r != '.') {
			return false
		}
	}
	return true
}

// authorityAfterLastAt is the host list when the userinfo ends at the last '@' before '/' or '?'.
func authorityAfterLastAt(rest string) string {
	if end := strings.IndexAny(rest, "/?"); end >= 0 {
		rest = rest[:end]
	}
	if at := strings.LastIndex(rest, "@"); at >= 0 {
		rest = rest[at+1:]
	}
	return rest
}

// authorityAfterFirstAt is the host list when the userinfo ends at the first '@' before any
// '/', which is how pgx and libpq read a PostgreSQL URL.
func authorityAfterFirstAt(rest string) string {
	if at := strings.IndexAny(rest, "@/"); at >= 0 && rest[at] == '@' {
		rest = rest[at+1:]
	}
	if end := strings.IndexAny(rest, "/?"); end >= 0 {
		rest = rest[:end]
	}
	return rest
}

// keyValue is one keyword and its unquoted value from a libpq connection string.
type keyValue struct{ key, value string }

// keyValuePairs reads a libpq keyword/value string the way libpq and pgx do: whitespace
// may surround "=", and a value may be single-quoted with backslash escapes. A host
// written inside another key's quoted value is therefore not a host.
func keyValuePairs(dsn string) []keyValue {
	const space = " \t\r\n"
	var pairs []keyValue
	rest := dsn
	for {
		rest = strings.TrimLeft(rest, space)
		eq := strings.IndexByte(rest, '=')
		if eq < 0 {
			return pairs
		}
		key := strings.TrimSpace(rest[:eq])
		rest = strings.TrimLeft(rest[eq+1:], space)
		quoted := strings.HasPrefix(rest, "'")
		if quoted {
			rest = rest[1:]
		}
		var value strings.Builder
		i := 0
		for ; i < len(rest); i++ {
			if rest[i] == '\\' && i+1 < len(rest) {
				i++
			} else if (quoted && rest[i] == '\'') || (!quoted && strings.IndexByte(space, rest[i]) >= 0) {
				break
			}
			value.WriteByte(rest[i])
		}
		rest = rest[min(i+1, len(rest)):]
		pairs = append(pairs, keyValue{key: key, value: value.String()})
	}
}

// ChecksOffInURI reports whether a mongodb:// URI itself turns certificate checks off
// (tlsInsecure, tlsAllowInvalidCertificates or tlsAllowInvalidHostnames), which the tool's own TLS flag does not show.
func ChecksOffInURI(uri string) bool {
	_, rawQuery, found := strings.Cut(uri, "?")
	if !found {
		return false
	}
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		// An unreadable query may still carry the flag, so count it as checks off.
		return true
	}
	for key, values := range query {
		switch strings.ToLower(key) {
		case "tlsinsecure", "tlsallowinvalidcertificates", "tlsallowinvalidhostnames":
			for _, value := range values {
				if strings.EqualFold(value, "true") {
					return true
				}
			}
		}
	}
	return false
}

// MySQLTarget refuses a remote MySQL address when tlsName (the DSN's tls= value) leaves the
// certificate unchecked: skip-verify and preferred. A named or true setting verifies, so it passes.
func MySQLTarget(flag, addr, tlsName string) error {
	if tlsName != "skip-verify" && tlsName != "preferred" {
		return nil
	}
	return UnverifiedTarget(flag, addr)
}

// PostgresTarget refuses a remote PostgreSQL URL whose sslmode leaves the certificate
// unchecked (require, prefer or allow). verify-ca and verify-full pass, and so does disable,
// which sends no TLS at all and so presents no certificate to check.
func PostgresTarget(flag, rawURL string) error {
	mode := postgresSSLMode(rawURL)
	if mode == "verify-ca" || mode == "verify-full" || mode == "disable" {
		return nil
	}
	return UnverifiedTarget(flag, rawURL)
}

// postgresSSLMode is the sslmode pgx and libpq would use: the last one given, whether the
// DSN is a URL (query) or a key=value string, so an earlier verify-full cannot hide a later require.
func postgresSSLMode(dsn string) string {
	mode := ""
	if hasURLScheme(dsn) {
		if _, rawQuery, found := strings.Cut(dsn, "?"); found {
			if query, err := url.ParseQuery(rawQuery); err == nil {
				if modes := query["sslmode"]; len(modes) > 0 {
					mode = modes[len(modes)-1]
				}
			}
		}
		return mode
	}
	for _, pair := range keyValuePairs(dsn) {
		if pair.key == "sslmode" {
			mode = pair.value
		}
	}
	return mode
}
