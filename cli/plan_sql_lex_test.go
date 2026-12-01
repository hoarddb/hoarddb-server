package cli

import (
	"strings"
	"testing"
)

// sqlLexAll returns every token of text up to the end of the input.
func sqlLexAll(text string, dialect sqlDialect) []sqlToken {
	lexer := newSQLLexer(strings.NewReader(text), dialect)
	var tokens []sqlToken
	for {
		token := lexer.next()
		if token.Kind == sqlTokEOF {
			return tokens
		}
		tokens = append(tokens, token)
	}
}

// TestSQLTokenizerKeepsNoLiteralBytes is the guarantee of the privacy section:
// a literal token carries its kind and length and never its bytes, for every
// literal kind either dialect writes.
func TestSQLTokenizerKeepsNoLiteralBytes(t *testing.T) {
	const canary = "CANARY-7731"
	cases := []struct {
		name    string
		dialect sqlDialect
		literal string
		kind    sqlTokenKind
	}{
		{"plain string", sqlMySQL, "'" + canary + "'", sqlTokString},
		{"doubled quote", sqlPostgres, "'" + canary + "''" + canary + "'", sqlTokString},
		{"mysql backslash escape", sqlMySQL, `'` + canary + `\'` + canary + `'`, sqlTokString},
		{"mysql double quoted string", sqlMySQL, `"` + canary + `"`, sqlTokString},
		{"postgres escape string", sqlPostgres, `E'` + canary + `\'` + canary + `'`, sqlTokString},
		{"national string", sqlMySQL, "N'" + canary + "'", sqlTokString},
		{"charset introducer", sqlMySQL, "_utf8mb4'" + canary + "'", sqlTokString},
		{"hex string", sqlMySQL, "X'" + canary + "'", sqlTokHex},
		{"bit string", sqlPostgres, "B'" + canary + "'", sqlTokBit},
		{"hex number", sqlMySQL, "0xCAFE99", sqlTokHex},
		{"number", sqlPostgres, "90210.5e-3", sqlTokNumber},
		{"dollar quoted", sqlPostgres, "$$" + canary + "$$", sqlTokDollar},
		{"tagged dollar quoted", sqlPostgres, "$body$" + canary + "$$ still inside $body$", sqlTokDollar},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tokens := sqlLexAll("select "+tc.literal+" from t", tc.dialect)
			if len(tokens) != 4 {
				t.Fatalf("lexed %d tokens, want select, one literal, from, t: %+v", len(tokens), tokens)
			}
			literal := tokens[1]
			if literal.Kind != tc.kind {
				t.Fatalf("literal lexed as kind %d, want %d", literal.Kind, tc.kind)
			}
			if literal.Text != "" {
				t.Fatalf("a literal token holds the text %q; it must hold no bytes", literal.Text)
			}
			if literal.Small != 0 {
				t.Fatalf("a literal token holds the number %d outside the DDL reader", literal.Small)
			}
			if literal.Length == 0 {
				t.Fatalf("a literal token lost its length")
			}
			for _, token := range tokens {
				if strings.Contains(token.Text, "CANARY") {
					t.Fatalf("token text %q carries literal bytes", token.Text)
				}
			}
			if shape := sqlNormalize("select "+tc.literal+" from t", tc.dialect); shape != "select ? from t" {
				t.Fatalf("shape %q, want %q", shape, "select ? from t")
			}
		})
	}
}

// TestSQLDialectStringsVersusIdentifiers pins the one place the dialects
// disagree about a token: a double quote is a MySQL string and a PostgreSQL
// identifier. The comment rules and the /*! bodies follow the same split.
func TestSQLDialectStringsVersusIdentifiers(t *testing.T) {
	mysql := sqlLexAll(`select "abc" from t`, sqlMySQL)
	if mysql[1].Kind != sqlTokString || mysql[1].Text != "" {
		t.Errorf(`MySQL "abc" lexed as %+v, want a string literal with no text`, mysql[1])
	}
	postgres := sqlLexAll(`select "abc" from t`, sqlPostgres)
	if postgres[1].Kind != sqlTokQuoted || postgres[1].Text != "abc" {
		t.Errorf(`PostgreSQL "abc" lexed as %+v, want the identifier abc`, postgres[1])
	}
	if tokens := sqlLexAll("select `a``b` from t", sqlMySQL); tokens[1].Text != "a`b" {
		t.Errorf("backtick identifier with a doubled backtick lexed as %q, want a`b", tokens[1].Text)
	}

	for _, tc := range []struct {
		name    string
		dialect sqlDialect
		text    string
		want    string
	}{
		{"mysql hash comment", sqlMySQL, "select 1 # note\n from t", "select ? from t"},
		{"postgres hash is an operator", sqlPostgres, "select a # b from t", "select a # b from t"},
		{"double dash needs a space in mysql", sqlMySQL, "select 5--3 from t", "select ? - - ? from t"},
		{"double dash comment in mysql", sqlMySQL, "select 5 -- note\n from t", "select ? from t"},
		{"double dash comment in postgres", sqlPostgres, "select 5--note\n from t", "select ? from t"},
		{"versioned body is sql in mysql", sqlMySQL, "/*!40101 select a */ from t", "select a from t"},
		{"versioned body is a comment in postgres", sqlPostgres, "/*!40101 select a */ select b from t", "select b from t"},
		{"nested comment in postgres", sqlPostgres, "select /* a /* b */ c */ d from t", "select d from t"},
		{"cast", sqlPostgres, "select a::int from t where b = $1 and c = :name and d = ?", "select a::int from t where b = ? and c = ? and d = ?"},
		{"in list", sqlMySQL, "select a from t where b in (1, 2, 3) and c in ('x')", "select a from t where b in (?) and c in (?)"},
		{"multi-row values", sqlMySQL, "insert into t (a, b) values (1, 'x'), (2, 'y')", "insert into t (a, b) values (?)"},
		{"keywords fold, identifiers keep case", sqlMySQL, "SELECT UserId FROM Users WHERE Id = 4", "select UserId from Users where Id = ?"},
	} {
		if got := sqlNormalize(tc.text, tc.dialect); got != tc.want {
			t.Errorf("%s: sqlNormalize(%q) = %q, want %q", tc.name, tc.text, got, tc.want)
		}
	}
}

// TestSQLLexerStatementEnds covers where a statement stops: the default
// delimiter, a MySQL DELIMITER line, and a semicolon inside a $$ body or a string.
func TestSQLLexerStatementEnds(t *testing.T) {
	count := func(text string, dialect sqlDialect) int {
		ends := 0
		for _, token := range sqlLexAll(text, dialect) {
			if token.Kind == sqlTokEnd {
				ends++
			}
		}
		return ends
	}
	if got := count("select 1; select ';'; select 2;", sqlMySQL); got != 3 {
		t.Errorf("a semicolon inside a string ended a statement: %d statements, want 3", got)
	}
	if got := count("create function f() returns int as $$ begin return 1; end $$ language plpgsql; select 1;", sqlPostgres); got != 2 {
		t.Errorf("a semicolon inside a $$ body ended a statement: %d statements, want 2", got)
	}
	trigger := "DELIMITER ;;\ncreate trigger t before insert on a for each row begin set @x = 1; set @y = 2; end;;\nDELIMITER ;\nselect 1;\n"
	if got := count(trigger, sqlMySQL); got != 2 {
		t.Errorf("DELIMITER ;; gave %d statements, want the trigger and the select", got)
	}
}

// FuzzSQLNormalizeDropsLiterals wraps arbitrary text in every literal form and
// requires that no byte of it survives into the shape text.
func FuzzSQLNormalizeDropsLiterals(f *testing.F) {
	for _, seed := range []string{"", "a'b", `a\'b`, "a''b", "$$", "$q$", "a\nb", "x -- y", "/*!40000 z */", "0x41", "\x00\xff"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, body string) {
		const canary = "QZXCANARYQZX"
		secret := strings.ReplaceAll(canary+body, `\`, `\\`)
		for _, dialect := range []sqlDialect{sqlMySQL, sqlPostgres} {
			quoted := strings.ReplaceAll(secret, "'", "''")
			if dialect == sqlMySQL {
				quoted = strings.ReplaceAll(secret, "'", `\'`)
			}
			text := "select a from t where b = '" + quoted + "' and c = 12345"
			if dialect == sqlPostgres {
				text += " and d = E'" + strings.ReplaceAll(secret, "'", `\'`) + "'"
			}
			if shape := sqlNormalize(text, dialect); strings.Contains(shape, "QZX") {
				t.Fatalf("%s: the shape %q carries bytes of a literal", dialect, shape)
			}
			for _, token := range sqlLexAll(text, dialect) {
				if token.isLiteral() && token.Text != "" {
					t.Fatalf("%s: a literal token holds text %q", dialect, token.Text)
				}
			}
		}
	})
}
