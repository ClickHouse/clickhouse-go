package clickhouse

import (
	"math"
	"math/big"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

func TestBindNumeric(t *testing.T) {
	_, err := bind(time.Local, `
	SELECT * FROM t WHERE col = $1
		AND col2 = $2
		AND col3 = $1
		ANS col4 = $3
		AND null_coll = $4
	)
	`, 1, 2, "I'm a string param", nil)
	var nilPtr *bool = nil
	var nilPtrPtr **any = nil
	valuedPtr := &([]any{123}[0])
	nilValuePtr := &([]any{nil}[0])
	_, err = bind(time.Local, `
	SELECT * FROM t WHERE col = $5
		AND col2 = $2
		AND col3 = $1
		AND col4 = $3
		AND col5 = $4
	`, nilPtr, valuedPtr, nilPtrPtr, nilValuePtr, &nilValuePtr)
	assert.NoError(t, err)

	if assert.NoError(t, err) {
		assets := []struct {
			query    string
			params   []any
			expected string
		}{
			{
				query:    "SELECT $1",
				params:   []any{1},
				expected: "SELECT 1",
			},
			{
				query:    "SELECT $2 $1 $3",
				params:   []any{1, 2, 3},
				expected: "SELECT 2 1 3",
			},
			{
				query:    "SELECT $2 $1 $3",
				params:   []any{"a", "b", "c"},
				expected: "SELECT 'b' 'a' 'c'",
			},
			{
				query:    "SELECT $2 $1",
				params:   []any{true, false},
				expected: "SELECT 0 1",
			},
		}

		for _, asset := range assets {
			if actual, err := bind(time.Local, asset.query, asset.params...); assert.NoError(t, err) {
				assert.Equal(t, asset.expected, actual)
			}
		}
	}
}

func TestBindNamed(t *testing.T) {
	_, err := bind(time.Local, `
	SELECT * FROM t WHERE col = @col1
		AND col2 = @col2
		AND col3 = @col1
		ANS col4 = @col3
		AND col  @> 42
		AND null_coll = @col4
	)
	`,
		Named("col1", 1),
		Named("col2", 2),
		Named("col3", "I'm a string param"),
		Named("col4", nil),
	)
	var nilPtr *bool = nil
	var nilPtrPtr **any = nil
	valuedPtr := &([]any{123}[0])
	nilValuePtr := &([]any{nil}[0])
	_, err = bind(time.Local, `
	SELECT * FROM t WHERE col =  @col1
		AND col2 =  @col2
		AND col3 =  @col3
		AND col4 =  @col4
		AND col5 =  @col5
	`,
		Named("col1", nilPtr),
		Named("col2", nilPtrPtr),
		Named("col3", valuedPtr),
		Named("col4", nilValuePtr),
		Named("col5", &nilValuePtr))
	assert.NoError(t, err)

	if assert.NoError(t, err) {
		assets := []struct {
			query    string
			params   []any
			expected string
		}{
			{
				query: "SELECT @col1",
				params: []any{
					Named("col1", 1),
				},
				expected: "SELECT 1",
			},
			{
				query: "SELECT @col2 @col1 @col3",
				params: []any{
					Named("col1", 1),
					Named("col2", 2),
					Named("col3", 3),
				},
				expected: "SELECT 2 1 3",
			},
			{
				query: "SELECT @col2 @col1 @col3",
				params: []any{
					Named("col1", "a"),
					Named("col2", "b"),
					Named("col3", "c"),
				},
				expected: "SELECT 'b' 'a' 'c'",
			},
			{
				query: "SELECT @col2 @col1",
				params: []any{
					Named("col1", true),
					Named("col2", false),
				},
				expected: "SELECT 0 1",
			},
		}
		for _, asset := range assets {
			if actual, err := bind(time.Local, asset.query, asset.params...); assert.NoError(t, err) {
				assert.Equal(t, asset.expected, actual)
			}
		}
	}
}

func TestBindPositional(t *testing.T) {
	_, err := bind(time.Local, `
	SELECT * FROM t WHERE col = ?
		AND col2 = ?
		AND col3 = ?
		ANS col4 = ?
		AND null_coll = ?
	)
	`, 1, 2, 1, "I'm a string param", nil)
	if assert.NoError(t, err) {
		assets := []struct {
			query    string
			params   []any
			expected string
		}{
			{
				query:    "SELECT ?",
				params:   []any{1},
				expected: "SELECT 1",
			},
			{
				query:    "SELECT ? ? ?",
				params:   []any{1, 2, 3},
				expected: "SELECT 1 2 3",
			},
			{
				query:    "SELECT ? ? ?",
				params:   []any{"a", "b", "c"},
				expected: "SELECT 'a' 'b' 'c'",
			},
			{
				query:    "SELECT ? ? '\\?'",
				params:   []any{"a", "b"},
				expected: "SELECT 'a' 'b' '?'",
			},
			{
				query:    "SELECT x where col = 'blah\\?' AND col2 = ?",
				params:   []any{"a"},
				expected: "SELECT x where col = 'blah?' AND col2 = 'a'",
			},
			{
				query:    "SELECT `field\\?` WHERE id = ?",
				params:   []any{42},
				expected: "SELECT `field\\?` WHERE id = 42",
			},
			{
				query:    `SELECT "field\?" WHERE id = ?`,
				params:   []any{42},
				expected: `SELECT "field\?" WHERE id = 42`,
			},
			{
				query:    "SELECT * FROM (SELECT '1' AS `field?`) WHERE `field?` = ?",
				params:   []any{"1"},
				expected: "SELECT * FROM (SELECT '1' AS `field?`) WHERE `field?` = '1'",
			},
			{
				query:    "SELECT * FROM t WHERE name = 'foo?bar' AND id = ?",
				params:   []any{42},
				expected: "SELECT * FROM t WHERE name = 'foo?bar' AND id = 42",
			},
			{
				query:    `SELECT * FROM t WHERE "field?" = ?`,
				params:   []any{"value"},
				expected: `SELECT * FROM t WHERE "field?" = 'value'`,
			},
			{
				query:    "SELECT 'it''s ? ok' WHERE id = ?",
				params:   []any{42},
				expected: "SELECT 'it''s ? ok' WHERE id = 42",
			},
			{
				query:    "SELECT ? ?",
				params:   []any{true, false},
				expected: "SELECT 1 0",
			},
		}

		for _, asset := range assets {
			if actual, err := bind(time.Local, asset.query, asset.params...); assert.NoError(t, err) {
				assert.Equal(t, asset.expected, actual)
			}
		}
	}

	_, err = bind(time.Local, `
	SELECT * FROM t WHERE col = ?
		AND col2 = ?
		AND col3 = ?
		ANS col4 = ?
		AND null_coll = ?
	)
	`, 1, 2, "I'm a string param", nil, Named("namedArg", nil))
	assert.Error(t, err)

	var nilPtr *bool = nil
	var nilPtrPtr **any = nil
	valuedPtr := &([]any{123}[0])
	nilValuePtr := &([]any{nil}[0])

	_, err = bind(time.Local, `
	SELECT * FROM t WHERE col = ?
		AND col2 = ?
		AND col3 = ?
		AND col4 = ?
		AND col5 = ?
	`, nilPtr, valuedPtr, nilPtrPtr, nilValuePtr, &nilValuePtr)
	assert.NoError(t, err)
}

func TestBindNumericQuotedContexts(t *testing.T) {
	assets := []struct {
		query    string
		params   []any
		expected string
	}{
		{
			query:    "SELECT '$1', $1",
			params:   []any{42},
			expected: "SELECT '$1', 42",
		},
		{
			query:    "SELECT `$1`, $1",
			params:   []any{"value"},
			expected: "SELECT `$1`, 'value'",
		},
		{
			query:    `SELECT "$1", $1`,
			params:   []any{true},
			expected: `SELECT "$1", 1`,
		},
		{
			query:    "SELECT 'it''s $1 ok', $1",
			params:   []any{42},
			expected: "SELECT 'it''s $1 ok', 42",
		},
	}

	for _, asset := range assets {
		actual, err := bind(time.Local, asset.query, asset.params...)
		require.NoError(t, err)
		assert.Equal(t, asset.expected, actual)
	}
}

func TestBindMixedParamsFormatsQuotedContexts(t *testing.T) {
	assets := []struct {
		query    string
		params   []any
		expected string
	}{
		{
			query:    "SELECT '$1', ?",
			params:   []any{42},
			expected: "SELECT '$1', 42",
		},
		{
			query:    "SELECT '?', $1",
			params:   []any{42},
			expected: "SELECT '?', 42",
		},
		{
			query:    "SELECT `$1?`, ?",
			params:   []any{"value"},
			expected: "SELECT `$1?`, 'value'",
		},
		{
			query:    `SELECT "$1?", $1`,
			params:   []any{"value"},
			expected: `SELECT "$1?", 'value'`,
		},
		{
			// The ? sits inside a // line comment, so it must not count as a
			// positional placeholder next to the numeric $1.
			query:    "SELECT $1 // ?\n, $1",
			params:   []any{42},
			expected: "SELECT 42 // ?\n, 42",
		},
	}

	for _, asset := range assets {
		actual, err := bind(time.Local, asset.query, asset.params...)
		require.NoError(t, err)
		assert.Equal(t, asset.expected, actual)
	}
}

func TestBindPositionalComments(t *testing.T) {
	assets := []struct {
		query    string
		params   []any
		expected string
	}{
		{
			query:    "SELECT ? FROM t -- comment ?\nWHERE x = ?",
			params:   []any{1, 2},
			expected: "SELECT 1 FROM t -- comment ?\nWHERE x = 2",
		},
		{
			query:    "SELECT ? # comment ?\nWHERE x = ?",
			params:   []any{1, 2},
			expected: "SELECT 1 # comment ?\nWHERE x = 2",
		},
		{
			query:    "SELECT ? /* ? ignored */, ?",
			params:   []any{1, 2},
			expected: "SELECT 1 /* ? ignored */, 2",
		},
		{
			// Block comments nest in ClickHouse: every ? until the outermost
			// "*/" is part of the comment.
			query:    "SELECT ? /* a /* ? */ ? */, ?",
			params:   []any{1, 2},
			expected: "SELECT 1 /* a /* ? */ ? */, 2",
		},
		{
			// A backslash inside a comment is left verbatim, not unescaped.
			query:    "SELECT ? -- \\?\n",
			params:   []any{1},
			expected: "SELECT 1 -- \\?\n",
		},
		{
			// "//" also starts a single-line comment in ClickHouse; the ? inside
			// it is not a placeholder, and the one after the newline still binds.
			query:    "SELECT ? // comment ?\n, ?",
			params:   []any{1, 2},
			expected: "SELECT 1 // comment ?\n, 2",
		},
		{
			// "//" inside a block comment is plain comment text, not a nested
			// line comment.
			query:    "SELECT ? /* // not a line comment */, ?",
			params:   []any{1, 2},
			expected: "SELECT 1 /* // not a line comment */, 2",
		},
		{
			// A lone "/" is division, not the start of a comment.
			query:    "SELECT 10/?",
			params:   []any{5},
			expected: "SELECT 10/5",
		},
	}

	for _, asset := range assets {
		actual, err := bind(time.Local, asset.query, asset.params...)
		require.NoError(t, err)
		assert.Equal(t, asset.expected, actual)
	}
}

func TestBindPositionalEscapedQuestionInIdentifier(t *testing.T) {
	// "\?" must stay verbatim inside identifier quotes and comments; only inside
	// single-quoted string literals (and raw text) is the backslash dropped.
	assets := []struct {
		query    string
		params   []any
		expected string
	}{
		{
			query:    "SELECT `a\\?b`, ?",
			params:   []any{42},
			expected: "SELECT `a\\?b`, 42",
		},
		{
			query:    `SELECT "a\?b", ?`,
			params:   []any{42},
			expected: `SELECT "a\?b", 42`,
		},
		{
			query:    "SELECT 'a\\?b', ?",
			params:   []any{42},
			expected: "SELECT 'a?b', 42",
		},
	}

	for _, asset := range assets {
		actual, err := bind(time.Local, asset.query, asset.params...)
		require.NoError(t, err)
		assert.Equal(t, asset.expected, actual)
	}
}

func TestBindNumericComments(t *testing.T) {
	assets := []struct {
		query    string
		params   []any
		expected string
	}{
		{
			// $2 only appears in a comment, so a single arg is sufficient and
			// must not raise "have no arg for $2".
			query:    "SELECT $1 -- $2\n, $1",
			params:   []any{42},
			expected: "SELECT 42 -- $2\n, 42",
		},
		{
			query:    "SELECT $1 /* $2 */",
			params:   []any{42},
			expected: "SELECT 42 /* $2 */",
		},
		{
			// "//" behaves like "--": $2 stays verbatim inside the comment, and
			// the scanner resumes binding after the newline.
			query:    "SELECT $1 // $2\n, $1",
			params:   []any{42},
			expected: "SELECT 42 // $2\n, 42",
		},
	}

	for _, asset := range assets {
		actual, err := bind(time.Local, asset.query, asset.params...)
		require.NoError(t, err)
		assert.Equal(t, asset.expected, actual)
	}
}

func TestBindNamedQuotedContexts(t *testing.T) {
	assets := []struct {
		query    string
		params   []any
		expected string
	}{
		{
			query:    "SELECT `col@x`, @id",
			params:   []any{Named("id", 42)},
			expected: "SELECT `col@x`, 42",
		},
		{
			query:    "SELECT 'literal @name', @id",
			params:   []any{Named("id", 7)},
			expected: "SELECT 'literal @name', 7",
		},
		{
			query:    `SELECT "col@x", @id`,
			params:   []any{Named("id", 7)},
			expected: `SELECT "col@x", 7`,
		},
		{
			query:    "SELECT @id -- @ignored\n",
			params:   []any{Named("id", 7)},
			expected: "SELECT 7 -- @ignored\n",
		},
		{
			query:    "SELECT @id # @ignored\n",
			params:   []any{Named("id", 7)},
			expected: "SELECT 7 # @ignored\n",
		},
		{
			query:    "SELECT @id /* @ignored */",
			params:   []any{Named("id", 7)},
			expected: "SELECT 7 /* @ignored */",
		},
		{
			query:    "SELECT @id // @ignored\n",
			params:   []any{Named("id", 7)},
			expected: "SELECT 7 // @ignored\n",
		},
	}

	for _, asset := range assets {
		actual, err := bind(time.Local, asset.query, asset.params...)
		require.NoError(t, err)
		assert.Equal(t, asset.expected, actual)
	}
}

func TestBindNamedUnbound(t *testing.T) {
	// A genuinely missing named parameter (outside any quoted context) must
	// still error through the scanner-based binder.
	_, err := bind(time.Local, "SELECT @a, @b", Named("a", 1))
	require.Error(t, err)
}

// TestBindNamedAtAfterToken checks that an "@" right after a name, a dot or a
// closing quote is not read as a placeholder: the server reads j.@a as a JSON
// subobject and u1@localhost as an account name (#2315).
func TestBindNamedAtAfterToken(t *testing.T) {
	cases := []struct {
		name     string
		query    string
		params   []any
		expected string
	}{
		{
			name:     "json subobject",
			query:    "SELECT toString(j.@a), toString(@p)",
			params:   []any{Named("p", "c")},
			expected: "SELECT toString(j.@a), toString('c')",
		},
		{
			name:     "json subobject with an arg of the same name",
			query:    "SELECT toString(j.@a), toString(@a)",
			params:   []any{Named("a", "c")},
			expected: "SELECT toString(j.@a), toString('c')",
		},
		{
			name:     "json subobject of a nested path",
			query:    "SELECT j.a.@b, @p",
			params:   []any{Named("p", 1)},
			expected: "SELECT j.a.@b, 1",
		},
		{
			name:     "unquoted host",
			query:    "CREATE USER IF NOT EXISTS u1@localhost IDENTIFIED BY @pw",
			params:   []any{Named("pw", "s3cret")},
			expected: "CREATE USER IF NOT EXISTS u1@localhost IDENTIFIED BY 's3cret'",
		},
		{
			name:     "quoted user name",
			query:    "CREATE USER 'u1'@localhost, `u2`@localhost, \"u3\"@localhost IDENTIFIED BY @pw",
			params:   []any{Named("pw", "s3cret")},
			expected: "CREATE USER 'u1'@localhost, `u2`@localhost, \"u3\"@localhost IDENTIFIED BY 's3cret'",
		},
		{
			name:     "json subobject after whitespace",
			query:    "SELECT j. @a, j.\n\t@b, @a",
			params:   []any{Named("a", "c")},
			expected: "SELECT j. @a, j.\n\t@b, 'c'",
		},
		{
			name:     "json subobject after comments",
			query:    "SELECT j./* c */@a, j. -- c\n@b, j.# c\n @c, j./* /* nested */ */ @d, @a",
			params:   []any{Named("a", "c")},
			expected: "SELECT j./* c */@a, j. -- c\n@b, j.# c\n @c, j./* /* nested */ */ @d, 'c'",
		},
		{
			name:     "dot in a string or a comment before a placeholder",
			query:    "SELECT 'a.' @a, /* . */ @a, `t.`@a",
			params:   []any{Named("a", 1)},
			expected: "SELECT 'a.' 1, /* . */ 1, `t.`1",
		},
		{
			name:     "placeholder right after a keyword",
			query:    "SELECT 'abc' LIKE@pattern, 'abc' ilike@pattern, 1 IN@s, NOT@b",
			params:   []any{Named("pattern", "a%"), Named("s", []int{1}), Named("b", 0)},
			expected: "SELECT 'abc' LIKE'a%', 'abc' ilike'a%', 1 IN[1], NOT0",
		},
		{
			name:     "placeholder right after a keyword in an access statement",
			query:    "CREATE USER u1@localhost IDENTIFIED BY@pw HOST LIKE@host",
			params:   []any{Named("pw", "s3cret"), Named("host", "%.example.com")},
			expected: "CREATE USER u1@localhost IDENTIFIED BY's3cret' HOST LIKE'%.example.com'",
		},
		{
			name:     "user names that are also keywords",
			query:    "CREATE USER name@localhost IDENTIFIED BY @pw; GRANT r TO u1@h, all@h2; DROP USER IF EXISTS max@localhost; EXECUTE AS ip@h",
			params:   []any{Named("pw", "s3cret"), Named("localhost", "x"), Named("h2", "x"), Named("h", "x")},
			expected: "CREATE USER name@localhost IDENTIFIED BY 's3cret'; GRANT r TO u1@h, all@h2; DROP USER IF EXISTS max@localhost; EXECUTE AS ip@h",
		},
		{
			name:     "accounts in grant, revoke and show grants",
			query:    "/* c */ GRANT SELECT ON db.* TO u1@localhost WITH GRANT OPTION; -- @x\n",
			params:   []any{Named("x", 1)},
			expected: "/* c */ GRANT SELECT ON db.* TO u1@localhost WITH GRANT OPTION; -- @x\n",
		},
		{
			name:     "accounts in revoke",
			query:    "revoke select on db.t from 'u1'@localhost, u2@host2",
			params:   []any{Named("x", 1)},
			expected: "revoke select on db.t from 'u1'@localhost, u2@host2",
		},
		{
			name:     "accounts in show grants",
			query:    "SHOW GRANTS FOR u1@localhost",
			params:   []any{Named("x", 1)},
			expected: "SHOW GRANTS FOR u1@localhost",
		},
		{
			name:     "user names that are also keywords in show grants",
			query:    "SHOW GRANTS FOR name@localhost; SELECT @pw",
			params:   []any{Named("pw", "s3cret"), Named("localhost", "x")},
			expected: "SHOW GRANTS FOR name@localhost; SELECT 's3cret'",
		},
		{
			name:     "user names that are also keywords in show grants lowercase",
			query:    "show grants for name@localhost; select @pw",
			params:   []any{Named("pw", "s3cret"), Named("localhost", "x")},
			expected: "show grants for name@localhost; select 's3cret'",
		},
		{
			name:     "user names that are also keywords in create user or replace",
			query:    "CREATE USER OR REPLACE name@localhost IDENTIFIED BY @pw",
			params:   []any{Named("pw", "s3cret"), Named("localhost", "x")},
			expected: "CREATE USER OR REPLACE name@localhost IDENTIFIED BY 's3cret'",
		},
		{
			name:     "user names that are also keywords in create user or replace lowercase",
			query:    "create user or replace name@localhost identified by @pw",
			params:   []any{Named("pw", "s3cret"), Named("localhost", "x")},
			expected: "create user or replace name@localhost identified by 's3cret'",
		},
		{
			name:     "replace as a table name before TO placeholder",
			query:    "GRANT SELECT ON db.replace TO@grantee",
			params:   []any{Named("grantee", "alice"), Named("localhost", "x")},
			expected: "GRANT SELECT ON db.replace TO'alice'",
		},
		{
			name:     "for as a table name before TO placeholder",
			query:    "GRANT SELECT ON db.for TO@grantee",
			params:   []any{Named("grantee", "alice"), Named("localhost", "x")},
			expected: "GRANT SELECT ON db.for TO'alice'",
		},
		{
			name:     "show grants for with a block comment before the account",
			query:    "SHOW GRANTS FOR /* c */ name@localhost",
			params:   []any{Named("localhost", "x")},
			expected: "SHOW GRANTS FOR /* c */ name@localhost",
		},
		{
			name:     "create user or replace with a block comment before the account",
			query:    "CREATE USER OR REPLACE /* c */ name@localhost IDENTIFIED BY @pw",
			params:   []any{Named("pw", "s3cret"), Named("localhost", "x")},
			expected: "CREATE USER OR REPLACE /* c */ name@localhost IDENTIFIED BY 's3cret'",
		},
		{
			name:     "create user with a block comment before the account",
			query:    "CREATE USER /* c */ name@localhost",
			params:   []any{Named("localhost", "x")},
			expected: "CREATE USER /* c */ name@localhost",
		},
		{
			name:     "create user with a line comment before the account",
			query:    "CREATE USER -- note\nname@localhost",
			params:   []any{Named("localhost", "x")},
			expected: "CREATE USER -- note\nname@localhost",
		},
		{
			name:     "placeholders after operators and punctuation",
			query:    "SELECT (@a),@a, -@a, x=@a, [@a], {'k':@a}",
			params:   []any{Named("a", 1)},
			expected: "SELECT (1),1, -1, x=1, [1], {'k':1}",
		},
		{
			name:     "placeholder at the start",
			query:    "@a",
			params:   []any{Named("a", 1)},
			expected: "1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			actual, err := bind(time.UTC, tc.query, tc.params...)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, actual)
		})
	}
}

// TestIsAccountStatement checks which statements may name accounts as
// user@host, so that only those keep an "@" right after a name (#2315).
func TestIsAccountStatement(t *testing.T) {
	for query, want := range map[string]bool{
		"CREATE USER u1@localhost":                  true,
		"create user if not exists u1@localhost":    true,
		"ALTER USER u1@localhost":                   true,
		"DROP USER IF EXISTS u1@localhost":          true,
		"CREATE ROW POLICY p ON t TO u1@localhost":  true,
		"CREATE SETTINGS PROFILE p TO u1@localhost": true,
		"CREATE QUOTA q TO u1@localhost":            true,
		"GRANT SELECT ON *.* TO u1@localhost":       true,
		"REVOKE SELECT ON *.* FROM u1@localhost":    true,
		"SHOW GRANTS FOR u1@localhost":              true,
		"SHOW CREATE USER u1@localhost":             true,
		"SET DEFAULT ROLE r TO u1@localhost":        true,
		"EXECUTE AS u1@localhost":                   true,
		"-- c\n/* c /* nested */ */ GRANT r TO u@h": true,
		"SELECT 'abc' LIKE@pattern":                 false,
		"CREATE TABLE t AS SELECT x@a":              false,
		"SHOW TABLES LIKE@p":                        false,
		"SET param_x = 1":                           false,
		"INSERT INTO t VALUES (@a)":                 false,
		"(SELECT 1)":                                false,
		"":                                          false,
	} {
		assert.Equal(t, want, isAccountStatement(query), query)
	}
}

func TestBindNamedDollar(t *testing.T) {
	for _, name := range []string{"id$x", "$x", "id$", "a$$b", "id$1"} {
		t.Run(name, func(t *testing.T) {
			got, err := bind(time.UTC, "SELECT @"+name+", @id", Named("id", 7), Named(name, 42))
			require.NoError(t, err)
			require.Equal(t, "SELECT 42, 7", got)

			_, err = bind(time.UTC, "SELECT @"+name, Named("id", 7))
			require.ErrorContains(t, err, "@"+name)
		})
	}
	t.Run("quoted_and_commented", func(t *testing.T) {
		query := "SELECT '@id$x', \"@id$x\", `@id$x`, @id$x /* @id$x */ -- @id$x\n"
		got, err := bind(time.UTC, query, Named("id$x", 42))
		require.NoError(t, err)
		require.Equal(t, "SELECT '@id$x', \"@id$x\", `@id$x`, 42 /* @id$x */ -- @id$x\n", got)
	})
	t.Run("date_named", func(t *testing.T) {
		value := time.Date(2026, 1, 2, 3, 4, 5, 123000000, time.UTC)
		got, err := bind(time.UTC, "SELECT @date$value", DateNamed("date$value", value, MilliSeconds))
		require.NoError(t, err)
		require.Equal(t, "SELECT toDateTime64('2026-01-02 03:04:05.123', 3)", got)
	})
}

func TestFormatTime(t *testing.T) {
	var (
		t1, _   = time.Parse("2006-01-02 15:04:05", "2022-01-12 15:00:00")
		tz, err = time.LoadLocation("Europe/London")
	)
	if assert.NoError(t, err) {
		val, _ := format(t1.Location(), Seconds, t1)
		if assert.Equal(t, "toDateTime('2022-01-12 15:00:00')", val) {
			val, _ = format(tz, Seconds, t1)
			assert.Equal(t, "toDateTime('2022-01-12 15:00:00', 'UTC')", val)
		}

		// test with pointer to time.Time
		val, _ = format(t1.Location(), Seconds, &t1)
		assert.Equal(t, "toDateTime('2022-01-12 15:00:00')", val)
	}

	// test with nil pointer to time.Time
	val, _ := format(time.UTC, Seconds, (*time.Time)(nil))
	assert.Equal(t, "NULL", val)
}

// TestFormatFloat is a regression test for issue #1862: a bound float64/float32
// used to fall through to fmt.Sprint, so 1.0 rendered as the bare literal "1"
// (which ClickHouse narrows to an integer type) and non-finite values rendered
// as "NaN"/"+Inf" which ClickHouse cannot parse.
func TestFormatFloat(t *testing.T) {
	cases := []struct {
		param    any
		expected string
	}{
		{float64(1.0), "cast(1, 'Float64')"},
		{float64(1.5), "cast(1.5, 'Float64')"},
		{float64(-2), "cast(-2, 'Float64')"},
		{float32(1.0), "cast(1, 'Float32')"},
		{float32(2.5), "cast(2.5, 'Float32')"},
		{math.Inf(1), "cast('inf', 'Float64')"},
		{math.Inf(-1), "cast('-inf', 'Float64')"},
		{math.NaN(), "cast('nan', 'Float64')"},
	}
	for _, c := range cases {
		val, err := format(time.UTC, Seconds, c.param)
		require.NoError(t, err)
		assert.Equal(t, c.expected, val)
	}
}

func TestFormatScaledTime(t *testing.T) {
	var (
		t1, _   = time.Parse("2006-01-02 15:04:05.000000000", "2022-01-12 15:00:00.123456789")
		tz, err = time.LoadLocation("Europe/London")
	)
	require.NoError(t, err)
	// seconds
	val, _ := format(t1.Location(), Seconds, t1)
	require.Equal(t, "toDateTime('2022-01-12 15:00:00')", val)
	val, _ = format(t1.Location(), Seconds, t1.In(time.Now().Location()))
	require.Equal(t, "toDateTime('1641999600')", val)
	val, _ = format(t1.Location(), Seconds, time.Unix(0, 0))
	require.Equal(t, "toDateTime(0)", val)
	val, _ = format(tz, Seconds, t1)
	require.Equal(t, "toDateTime('2022-01-12 15:00:00', 'UTC')", val)
	// milliseconds
	val, _ = format(t1.Location(), MilliSeconds, t1)
	require.Equal(t, "toDateTime64('2022-01-12 15:00:00.123', 3)", val)
	val, _ = format(t1.Location(), MilliSeconds, t1.In(time.Now().Location()))
	require.Equal(t, "toDateTime64('1641999600123', 3)", val)
	val, _ = format(t1.Location(), MilliSeconds, time.Unix(0, 0))
	require.Equal(t, "toDateTime(0)", val)
	val, _ = format(tz, MilliSeconds, t1)
	require.Equal(t, "toDateTime64('2022-01-12 15:00:00.123', 3, 'UTC')", val)
	// microseconds
	val, _ = format(t1.Location(), MicroSeconds, t1)
	require.Equal(t, "toDateTime64('2022-01-12 15:00:00.123456', 6)", val)
	val, _ = format(t1.Location(), MicroSeconds, t1.In(time.Now().Location()))
	require.Equal(t, "toDateTime64('1641999600123456', 6)", val)
	val, _ = format(t1.Location(), MicroSeconds, time.Unix(0, 0))
	require.Equal(t, "toDateTime(0)", val)
	val, _ = format(tz, MicroSeconds, t1)
	require.Equal(t, "toDateTime64('2022-01-12 15:00:00.123456', 6, 'UTC')", val)
	// nanoseconds
	val, _ = format(t1.Location(), NanoSeconds, t1)
	require.Equal(t, "toDateTime64('2022-01-12 15:00:00.123456789', 9)", val)
	val, _ = format(t1.Location(), NanoSeconds, t1.In(time.Now().Location()))
	require.Equal(t, "toDateTime64('1641999600123456789', 9)", val)
	val, _ = format(t1.Location(), NanoSeconds, time.Unix(0, 0))
	require.Equal(t, "toDateTime(0)", val)
	val, _ = format(tz, NanoSeconds, t1)
	require.Equal(t, "toDateTime64('2022-01-12 15:00:00.123456789', 9, 'UTC')", val)
}

func TestStringBasedType(t *testing.T) {
	type (
		SupperString       string
		SupperSupperString string
	)
	val, _ := format(time.UTC, Seconds, SupperString("a"))
	require.Equal(t, "'a'", val)
	val, _ = format(time.UTC, Seconds, SupperSupperString("a"))
	require.Equal(t, "'a'", val)
	val, _ = format(time.UTC, Seconds, []SupperSupperString{"a", "b", "c"})
	require.Equal(t, "['a', 'b', 'c']", val)
}

func TestFormatGroup(t *testing.T) {
	groupSet := GroupSet{Value: []any{"A", 1}}
	val, _ := format(time.UTC, Seconds, groupSet)
	assert.Equal(t, "('A', 1)", val)
	{
		tuples := []GroupSet{
			{Value: []any{"A", 1}},
			{Value: []any{"B", 2}},
		}
		val, _ = format(time.UTC, Seconds, tuples)
		assert.Equal(t, "('A', 1), ('B', 2)", val)
	}
}

func TestFormatArray(t *testing.T) {
	arraySet := ArraySet{"A", 1}
	val, _ := format(time.UTC, Seconds, arraySet)
	assert.Equal(t, "['A', 1]", val)
}

func TestFormatMap(t *testing.T) {
	val, _ := format(time.UTC, Seconds, map[string]uint8{"a": 1})
	assert.Equal(t, "map('a', 1)", val)
}

func TestFormatMapEscapesStringKeys(t *testing.T) {
	val, err := format(time.UTC, Seconds, map[string]uint8{`a'b\c`: 1})
	require.NoError(t, err)
	assert.Equal(t, `map('a\'b\\c', 1)`, val)
}

func TestTimezoneSQLEscaping(t *testing.T) {
	t.Run("prevent SQL injection via timezone name", func(t *testing.T) {
		maliciousLoc := time.FixedZone("UTC') UNION ALL SELECT 1,2,3 --", 0)
		time.LoadLocation(maliciousLoc.String())
		maliciousTime := time.Now().In(maliciousLoc)

		val, err := format(time.UTC, Seconds, maliciousTime)
		require.Error(t, err)
		assert.Equal(t, "", val)
		assert.ErrorIs(t, err, ErrInvalidTimezone)
	})

	t.Run("prevent SQL injection via timezone name with milliseconds", func(t *testing.T) {
		maliciousLoc := time.FixedZone("America/New_York'); DROP TABLE users; --", 0)
		maliciousTime := time.Now().In(maliciousLoc)

		val, err := format(time.UTC, MilliSeconds, maliciousTime)
		require.Error(t, err)
		assert.Equal(t, "", val)
		assert.ErrorIs(t, err, ErrInvalidTimezone)
	})

	t.Run("prevent SQL injection via timezone with backslashes", func(t *testing.T) {
		maliciousLoc := time.FixedZone(`UTC\' OR 1=1 --`, 0)
		maliciousTime := time.Now().In(maliciousLoc)

		val, err := format(time.UTC, Seconds, maliciousTime)
		// require.NoError(t, err)
		require.Error(t, err)
		assert.Equal(t, "", val)
		assert.ErrorIs(t, err, ErrInvalidTimezone)
	})

	t.Run("normal timezone names remain unaffected", func(t *testing.T) {
		// Test that normal, safe timezone names still work correctly
		normalLoc := time.FixedZone("America/New_York", -5*3600)
		normalTime := time.Now().In(normalLoc)

		val, err := format(time.UTC, Seconds, normalTime)
		require.NoError(t, err)

		// Should contain the timezone name without any escaping
		assert.Contains(t, val, "'America/New_York'")
		assert.NotContains(t, val, `\'`, "Normal timezone names should not have escaped quotes")
		assert.Contains(t, val, "toDateTime(")
	})

	// Query-parameter formatting writes times as epoch digits and never
	// includes the timezone name, so a malicious name has nothing to leak
	// into. These lock that in for both the nested and top-level paths.
	t.Run("timezone name never reaches query-parameter text", func(t *testing.T) {
		maliciousLoc := time.FixedZone("UTC') UNION ALL SELECT 1,2,3 --", 0)
		maliciousTime := time.Date(2020, 1, 2, 3, 4, 5, 0, maliciousLoc)

		// Nested inside a composite value.
		val, err := formatValue(time.UTC, Seconds, []time.Time{maliciousTime}, formatParamText)
		require.NoError(t, err)
		assert.Equal(t, "['1577934245']", val)

		// Top-level Named value.
		opts := &QueryOptions{}
		_, err = bindQueryOrAppendParameters(true, opts, "SELECT {d:DateTime}", time.UTC,
			driver.NamedValue{Name: "d", Value: maliciousTime})
		require.NoError(t, err)
		assert.Equal(t, "1577934245", opts.parameters["d"])
	})

	t.Run("malicious string stays escaped in query-parameter text", func(t *testing.T) {
		payload := `'} UNION ALL SELECT 1 --`
		val, err := formatValue(time.UTC, Seconds, map[string]string{"k": payload}, formatParamText)
		require.NoError(t, err)
		assert.Equal(t, `{'k':'\'} UNION ALL SELECT 1 --'}`, val)
	})
}

// a simple (non thread safe) ordered map, implementing the column.OrderedMap interface
type OrderedMap struct {
	keys   []any
	values map[any]any
}

func NewOrderedMap() *OrderedMap {
	om := OrderedMap{}
	om.keys = []any{}
	om.values = map[any]any{}
	return &om
}

func (om *OrderedMap) Get(key any) (any, bool) {
	if value, present := om.values[key]; present {
		return value, present
	}
	return nil, false
}

func (om *OrderedMap) Put(key any, value any) {
	if _, present := om.values[key]; present {
		om.values[key] = value
		return
	}
	om.keys = append(om.keys, key)
	om.values[key] = value
}

func (om *OrderedMap) Keys() <-chan any {
	ch := make(chan any)
	go func() {
		defer close(ch)
		for _, key := range om.keys {
			ch <- key
		}
	}()
	return ch
}

func TestFormatMapOrdered(t *testing.T) {
	om := NewOrderedMap()
	om.Put("b", 2)
	om.Put("a", 1)

	val, _ := format(time.UTC, Seconds, om)
	assert.Equal(t, "map('b', 2, 'a', 1)", val)
}

// TestFormatValueModes covers the fixes for #1891 and #1898. The server
// parses {name:Type} query parameters as text, not SQL: bools must be
// true/false instead of 1/0, maps {'k':v} instead of map('k', v), floats
// plain numbers instead of cast(...), times quoted epoch strings instead of
// toDateTime(...). Client-side binding (the ?/$1/@name placeholders) must
// keep the SQL forms. Both hold at any nesting depth.
func TestFormatValueModes(t *testing.T) {
	tru, fls := true, false
	ts := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		name       string
		value      any
		queryParam string // formatParamText (server-side {name:Type} parameter)
		bindSQL    string // formatSQL (client-side bind substitution)
	}{
		{"scalar true", true, "true", "1"},
		{"scalar false", false, "false", "0"},
		{"Array(Bool)", []bool{true, false}, "[true, false]", "[1, 0]"},
		{"Array(Array(Bool))", [][]bool{{true}, {false}}, "[[true], [false]]", "[[1], [0]]"},
		// nullable bools: real values change format, nil stays NULL
		{"Array(Nullable(Bool))", []*bool{&tru, nil, &fls}, "[true, NULL, false]", "[1, NULL, 0]"},
		// maps: text format vs map() SQL function (#1898)
		{"Map(String, Bool)", map[string]bool{"a": true}, "{'a':true}", "map('a', 1)"},
		{"Map(String, String)", map[string]string{"a": "b"}, "{'a':'b'}", "map('a', 'b')"},
		{"empty map", map[string]string{}, "{}", "map()"},
		{"Map string key escaping", map[string]uint8{`a'b\c`: 1}, `{'a\'b\\c':1}`, `map('a\'b\\c', 1)`},
		{"Map(String, Map(String, Bool))",
			map[string]map[string]bool{"a": {"x": true}},
			"{'a':{'x':true}}", "map('a', map('x', 1))"},
		{"Array(Map(String, Bool))",
			[]map[string]bool{{"a": true}, {"b": false}},
			"[{'a':true}, {'b':false}]", "[map('a', 1), map('b', 0)]"},
		{"Map(String, Array(Bool))",
			map[string][]bool{"a": {true, false}},
			"{'a':[true, false]}", "map('a', [1, 0])"},
		{"Map(Bool, String) key formatting", map[bool]string{true: "x"}, "{true:'x'}", "map(1, 'x')"},
		// floats: plain text vs cast() SQL function
		{"Float64", 1.5, "1.5", "cast(1.5, 'Float64')"},
		{"Float32", float32(1.5), "1.5", "cast(1.5, 'Float32')"},
		{"Float64 NaN", math.NaN(), "nan", "cast('nan', 'Float64')"},
		{"Float64 +Inf", math.Inf(1), "inf", "cast('inf', 'Float64')"},
		{"Float64 -Inf", math.Inf(-1), "-inf", "cast('-inf', 'Float64')"},
		{"Map(String, Float64)", map[string]float64{"a": 1.5}, "{'a':1.5}", "map('a', cast(1.5, 'Float64'))"},
		// nested times: quoted epoch (zone-free) vs toDateTime() SQL function
		{"Array(DateTime)", []time.Time{ts},
			"['1577934245']", "[toDateTime('2020-01-02 03:04:05')]"},
		{"Map(String, DateTime)", map[string]time.Time{"a": ts},
			"{'a':'1577934245'}", "map('a', toDateTime('2020-01-02 03:04:05'))"},
		// a sub-second time keeps its fraction in param mode (for DateTime64)
		{"Map(String, DateTime64)", map[string]time.Time{"a": ts.Add(123 * time.Millisecond)},
			"{'a':'1577934245.123'}", "map('a', toDateTime('2020-01-02 03:04:05'))"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := formatValue(time.UTC, Seconds, tc.value, formatParamText)
			require.NoError(t, err)
			assert.Equal(t, tc.queryParam, got, "server-side query-parameter formatting")

			got, err = formatValue(time.UTC, Seconds, tc.value, formatSQL)
			require.NoError(t, err)
			assert.Equal(t, tc.bindSQL, got, "client-side bind formatting must be unchanged")
		})
	}
}

// TestFormatTimeParam checks how a time.Time is rendered as a query
// parameter: epoch seconds, so the instant survives no matter which timezone
// the value carries or the parameter declares. Sub-second values keep their
// fraction trimmed to milli/micro/nanoseconds so a DateTime64 parameter
// doesn't lose precision.
func TestFormatTimeParam(t *testing.T) {
	base := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC) // epoch 1577934245
	tokyo := time.FixedZone("Asia/Tokyo", 9*3600)
	cases := []struct {
		name string
		in   time.Time
		want string
	}{
		{"whole seconds", base, "1577934245"},
		{"milliseconds", base.Add(123 * time.Millisecond), "1577934245.123"},
		{"microseconds", base.Add(123456 * time.Microsecond), "1577934245.123456"},
		{"nanoseconds", base.Add(123456789 * time.Nanosecond), "1577934245.123456789"},
		// the same instant expressed in another zone renders identically
		{"non-UTC zone, same instant", base.In(tokyo), "1577934245"},
		// pre-1970 instants: the sign must cover the fraction too
		// (-86400.5 seconds, not -86401 + 0.5)
		{"pre-1970 sub-second", time.Date(1969, 12, 30, 23, 59, 59, 500000000, time.UTC), "-86400.500"},
		{"pre-1970 whole second", time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC), "-86400"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, formatTimeParam(tc.in))
		})
	}
}

// TestFormatTimeWithScale checks how a DateNamed value is rendered as a
// query parameter: epoch seconds like formatTimeParam, but with the
// fraction width fixed by the scale rather than inferred from the value,
// dropping anything finer.
func TestFormatTimeWithScale(t *testing.T) {
	base := time.Date(2020, 1, 2, 3, 4, 5, 123456789, time.UTC) // epoch 1577934245.123456789
	tokyo := time.FixedZone("Asia/Tokyo", 9*3600)
	cases := []struct {
		name  string
		in    time.Time
		scale TimeUnit
		want  string
	}{
		{"Seconds truncates fraction", base, Seconds, "1577934245"},
		{"MilliSeconds", base, MilliSeconds, "1577934245.123"},
		{"MicroSeconds", base, MicroSeconds, "1577934245.123456"},
		{"NanoSeconds", base, NanoSeconds, "1577934245.123456789"},
		// fixed width even when the value is coarser than the scale
		{"whole second at MilliSeconds", base.Truncate(time.Second), MilliSeconds, "1577934245.000"},
		// the same instant expressed in another zone renders identically
		{"non-UTC zone, same instant", base.In(tokyo), MilliSeconds, "1577934245.123"},
		// pre-1970: the sign must cover the fraction too
		{"pre-1970 sub-second", time.Date(1969, 12, 30, 23, 59, 59, 500000000, time.UTC), MilliSeconds, "-86400.500"},
		{"pre-1970 whole second at MilliSeconds", time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC), MilliSeconds, "-86400.000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, formatTimeWithScale(tc.in, tc.scale))
		})
	}
}

// TestNilQueryParameter checks that a nil sent as a query parameter becomes
// `\N` — the whole-text NULL marker. The `NULL` keyword only works nested
// inside composites; at the top level the server would read it as the string
// "NULL" or fail to parse it.
func TestNilQueryParameter(t *testing.T) {
	nilBytes := []byte(nil)
	cases := []struct {
		name  string
		value any
		want  string
	}{
		{"untyped nil", nil, `\N`},
		{"nil *string", (*string)(nil), `\N`},
		{"nil *time.Time", (*time.Time)(nil), `\N`},
		{"nil *int", (*int)(nil), `\N`},
		{"nil *time.Duration", (*time.Duration)(nil), `\N`},
		{"nil []byte", []byte(nil), `\N`},
		{"pointer to nil []byte", &nilBytes, `\N`},
		// nils nested inside a composite keep the NULL keyword
		{"nil inside array", []*string{nil}, "[NULL]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, opts, "SELECT {p:Nullable(String)}", time.UTC,
				driver.NamedValue{Name: "p", Value: tc.value})
			require.NoError(t, err)
			assert.Equal(t, tc.want, opts.parameters["p"])
		})
	}
}

func TestByteAndDurationQueryParameter(t *testing.T) {
	opts := &QueryOptions{}
	_, err := bindQueryOrAppendParameters(true, opts, "SELECT {p:String}", time.UTC,
		driver.NamedValue{Name: "p", Value: []byte("AB")})
	require.NoError(t, err)
	assert.Equal(t, "AB", opts.parameters["p"])

	// *[]byte must be dereferenced and sent raw, same as []byte, or the
	// value falls through to formatValue and the server stores the quoted
	// form verbatim.
	bytesVal := []byte("AB")
	opts = &QueryOptions{}
	_, err = bindQueryOrAppendParameters(true, opts, "SELECT {p:String}", time.UTC,
		driver.NamedValue{Name: "p", Value: &bytesVal})
	require.NoError(t, err)
	assert.Equal(t, "AB", opts.parameters["p"])

	opts = &QueryOptions{}
	_, err = bindQueryOrAppendParameters(true, opts, "SELECT {p:Time}", time.UTC,
		driver.NamedValue{Name: "p", Value: time.Hour + 2*time.Minute + 3*time.Second})
	require.NoError(t, err)
	assert.Equal(t, "01:02:03", opts.parameters["p"])
}

// TestFormatValueModesOrderedMap checks that ordered maps switch syntax
// between the two modes just like plain Go maps do.
func TestFormatValueModesOrderedMap(t *testing.T) {
	om := NewOrderedMap()
	om.Put("b", true)
	om.Put("a", false)

	got, err := formatValue(time.UTC, Seconds, om, formatParamText)
	require.NoError(t, err)
	assert.Equal(t, "{'b':true,'a':false}", got)

	got, err = formatValue(time.UTC, Seconds, om, formatSQL)
	require.NoError(t, err)
	assert.Equal(t, "map('b', 1, 'a', 0)", got)
}

func TestBindNamedWithTernaryOperator(t *testing.T) {
	sqls := []string{
		`SELECT if(@arg1,@arg2,@arg3)`, // correct
		`SELECT @arg1?@arg2:@arg3`,     // failed here
	}
	for _, sql := range sqls {
		_, err := bind(time.Local, sql,
			Named("arg1", 0),
			Named("arg2", 1),
			Named("arg3", 2))
		assert.NoError(t, err)
	}
}

func BenchmarkBindNumeric(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, err := bind(time.Local, `
		SELECT * FROM t WHERE col = $1
			AND col2 = $2
			AND col3 = $1
			ANS col4 = $3
			AND null_coll = $4
		)
		`, 1, 2, "I'm a string param", nil)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBindPositional(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, err := bind(time.Local, `
		SELECT * FROM t WHERE col = ?
			AND col2 = ?
			AND col3 = ?
			ANS col4 = ?
			AND null_coll = ?
		)
		`, 1, 2, 1, "I'm a string param", nil)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// TestFormatBigInt covers #1917: a big.Int (the Go type behind Int128, UInt128,
// Int256 and UInt256) must bind as a numeric value, not a quoted string. In SQL
// mode it wraps the exact decimal in the narrowest wide-integer conversion that
// fits, so the value keeps full precision and an integer type — a bare decimal
// wider than 64 bits is read by the server as Float64 and loses precision. In
// query-parameter text mode the {name:Type} placeholder declares the type, so
// the bare decimal is sent as-is.
func TestFormatBigInt(t *testing.T) {
	pow2 := func(n uint) *big.Int { return new(big.Int).Lsh(big.NewInt(1), n) }
	sub1 := func(v *big.Int) *big.Int { return new(big.Int).Sub(v, big.NewInt(1)) }
	add := func(v *big.Int, n int64) *big.Int { return new(big.Int).Add(v, big.NewInt(n)) }

	int128Max := sub1(pow2(127))
	int128Min := new(big.Int).Neg(pow2(127))
	uint128Max := sub1(pow2(128))
	int256Max := sub1(pow2(255))
	int256Min := new(big.Int).Neg(pow2(255))
	uint256Max := sub1(pow2(256))

	cases := []struct {
		name    string
		v       *big.Int
		fn      string // expected wide-integer conversion in SQL mode
		wantErr bool   // SQL mode errors: value fits no ClickHouse integer type
	}{
		{"small positive", big.NewInt(42), "toInt128", false},
		{"small negative", big.NewInt(-42), "toInt128", false},
		{"zero", big.NewInt(0), "toInt128", false},
		{"Int128 max", int128Max, "toInt128", false},
		{"Int128 max + 1 spills to UInt128", add(int128Max, 1), "toUInt128", false},
		{"Int128 min", int128Min, "toInt128", false},
		{"Int128 min - 1 spills to Int256", add(int128Min, -1), "toInt256", false},
		{"UInt128 max", uint128Max, "toUInt128", false},
		{"UInt128 max + 1 spills to Int256", add(uint128Max, 1), "toInt256", false},
		{"Int256 max", int256Max, "toInt256", false},
		{"Int256 max + 1 spills to UInt256", add(int256Max, 1), "toUInt256", false},
		{"Int256 min", int256Min, "toInt256", false},
		{"UInt256 max", uint256Max, "toUInt256", false},
		{"above UInt256 max is out of range", add(uint256Max, 1), "", true},
		{"below Int256 min is out of range", add(int256Min, -1), "", true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			wantSQL := c.fn + "('" + c.v.String() + "')"

			// The *big.Int and big.Int value forms format identically.
			for _, in := range []any{c.v, *c.v} {
				// SQL mode (client-side bind).
				got, err := format(time.Local, Seconds, in)
				if c.wantErr {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					assert.Equal(t, wantSQL, got)
				}

				// Query-parameter text mode: always the bare decimal, whatever
				// the magnitude — the declared {name:Type} tells the server how
				// to read it, so there is no range error here.
				gotParam, err := formatValue(time.Local, Seconds, in, formatParamText)
				require.NoError(t, err)
				assert.Equal(t, c.v.String(), gotParam)
			}
		})
	}

	// A nil *big.Int is NULL in both modes. The query-parameter path maps a
	// top-level nil to \N before it reaches formatValue; nested (and in SQL
	// mode) it renders as NULL.
	for _, mode := range []formatMode{formatSQL, formatParamText} {
		got, err := formatValue(time.Local, Seconds, (*big.Int)(nil), mode)
		require.NoError(t, err)
		assert.Equal(t, "NULL", got)
	}
}

// TestBindBigInt checks a big.Int binds correctly through every client-side
// placeholder style (?, $1, @name) and inside arrays, and that sibling argument
// types keep their existing formatting (#1917).
func TestBindBigInt(t *testing.T) {
	huge, _ := new(big.Int).SetString("170141183460469231731687303715884105727", 10) // Int128 max
	wrapped := "toInt128('170141183460469231731687303715884105727')"
	uint256Max, _ := new(big.Int).SetString("115792089237316195423570985008687907853269984665640564039457584007913129639935", 10)
	int256Max, _ := new(big.Int).SetString("57896044618658097711785492504343953926634992332820282019728792003956564819967", 10)

	cases := []struct {
		name     string
		query    string
		args     []any
		expected string
	}{
		{"positional", "SELECT toTypeName(?)", []any{huge}, "SELECT toTypeName(" + wrapped + ")"},
		{"numeric", "SELECT $1", []any{huge}, "SELECT " + wrapped},
		{"named", "SELECT @v", []any{Named("v", huge)}, "SELECT " + wrapped},
		{"value not pointer", "SELECT ?", []any{*huge}, "SELECT " + wrapped},
		{"array", "SELECT ?", []any{[]*big.Int{big.NewInt(1), big.NewInt(-2)}},
			"SELECT [toInt128('1'), toInt128('-2')]"},
		// A mixed-width []*big.Int binds with one wide type for the whole array,
		// not per-element toInt128/toUInt256 (which have no common ClickHouse
		// type unless use_variant_as_common_type is on — off by default before
		// 26.x), so WHERE ... IN ? keeps matching (#1917).
		{"mixed-width array uses one wide type", "SELECT ?",
			[]any{[]*big.Int{big.NewInt(1), uint256Max}},
			"SELECT [toUInt256('1'), toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935')]"},
		// A negative value keeps the array signed; the widest element still
		// decides the type (here Int256).
		{"signed mixed-width array uses one signed type", "SELECT ?",
			[]any{[]*big.Int{big.NewInt(-1), int256Max}},
			"SELECT [toInt256('-1'), toInt256('57896044618658097711785492504343953926634992332820282019728792003956564819967')]"},
		// No single wide type holds both a negative value and one above Int256's
		// max, so it falls back to per-element formatting (unchanged behavior).
		{"untypeable range falls back to per-element", "SELECT ?",
			[]any{[]*big.Int{big.NewInt(-1), uint256Max}},
			"SELECT [toInt128('-1'), toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935')]"},
		// clickhouse.ArraySet reaches the array literal by a different code path
		// than a plain slice and must get the same single-type treatment.
		{"ArraySet mixed-width uses one wide type", "SELECT ?",
			[]any{ArraySet{big.NewInt(1), uint256Max}},
			"SELECT [toUInt256('1'), toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935')]"},
		{"tuple", "SELECT ?", []any{GroupSet{Value: []any{big.NewInt(1), "x"}}},
			"SELECT (toInt128('1'), 'x')"},
		{"map value", "SELECT ?", []any{map[string]*big.Int{"k": big.NewInt(1)}},
			"SELECT map('k', toInt128('1'))"},
		{"nil pointer is NULL", "SELECT ?", []any{(*big.Int)(nil)}, "SELECT NULL"},
		// contrast: sibling argument types must be unaffected by the big.Int cases
		{"int64 stays a bare literal", "SELECT ?", []any{int64(42)}, "SELECT 42"},
		{"string stays quoted", "SELECT ?", []any{"42"}, "SELECT '42'"},
		{"other Stringer stays quoted", "SELECT ?", []any{stringerForBigIntTest("42")}, "SELECT '42'"},
		// Contrast: other fmt.Stringer types (decimal.Decimal, and likewise
		// big.Float/big.Rat) still bind as quoted strings. The #1917 symptom for
		// those types is a separate, still-open limitation; this case asserts
		// the current behavior only to prove the big.Int handling does not
		// change it, not to endorse it as correct.
		{"decimal.Decimal stays quoted", "SELECT ?", []any{decimal.New(4242, -2)}, "SELECT '42.42'"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := bind(time.Local, c.query, c.args...)
			require.NoError(t, err)
			assert.Equal(t, c.expected, got)
		})
	}
}

// TestBindBigIntQueryParameter drives a big.Int through the server-side
// {name:Type} query-parameter entry point (bindQueryOrAppendParameters). The
// value must be sent as a bare decimal — the declared type tells the server how
// to parse it — not caught by the string/time raw-value shortcuts and not
// SQL-wrapped (#1917). A top-level nil still maps to \N.
func TestBindBigIntQueryParameter(t *testing.T) {
	huge, _ := new(big.Int).SetString("170141183460469231731687303715884105727", 10)
	cases := []struct {
		name  string
		value any
		want  string
	}{
		{"pointer", huge, "170141183460469231731687303715884105727"},
		{"value", *huge, "170141183460469231731687303715884105727"},
		{"negative", big.NewInt(-42), "-42"},
		{"nil pointer", (*big.Int)(nil), `\N`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, opts, "SELECT {v:Int128}", time.UTC,
				driver.NamedValue{Name: "v", Value: tc.value})
			require.NoError(t, err)
			assert.Equal(t, tc.want, opts.parameters["v"])
		})
	}
}

// stringerForBigIntTest is a non-big.Int fmt.Stringer used to prove the big.Int
// cases don't shadow the general Stringer handling.
type stringerForBigIntTest string

func (s stringerForBigIntTest) String() string { return string(s) }

func BenchmarkBindNamed(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, err := bind(time.Local, `
		SELECT * FROM t WHERE col = @col1
			AND col2 = @col2
			AND col3 = @col1
			ANS col4 = @col3
			AND null_coll = @col4
		)
		`,
			Named("col1", 1),
			Named("col2", 2),
			Named("col3", "I'm a string param"),
			Named("col4", nil),
		)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// TestBindDuration checks that time.Duration (the ScanType for ClickHouse
// Time/Time64) binds as a Time-parseable literal, not Go's duration string.
func TestBindDuration(t *testing.T) {
	q, err := bind(time.UTC, "SELECT toTime(?)", 14*time.Hour+30*time.Minute)
	assert.NoError(t, err)
	assert.Equal(t, "SELECT toTime('14:30:00')", q)

	// *time.Duration and zero / fractional / negative values
	d := 1*time.Second + 250*time.Millisecond
	q, err = bind(time.UTC, "SELECT ?", &d)
	assert.NoError(t, err)
	assert.Equal(t, "SELECT '00:00:01.25'", q)

	q, err = bind(time.UTC, "SELECT ?", time.Duration(0))
	assert.NoError(t, err)
	assert.Equal(t, "SELECT '00:00:00'", q)

	q, err = bind(time.UTC, "SELECT ?", -90*time.Second)
	assert.NoError(t, err)
	assert.Equal(t, "SELECT '-00:01:30'", q)

	var nilDur *time.Duration
	q, err = bind(time.UTC, "SELECT ?", nilDur)
	assert.NoError(t, err)
	assert.Equal(t, "SELECT NULL", q)
}

// TestBindBytes checks that []byte binds as a String literal (with the same
// escaping as string), not as Array(UInt8).
func TestBindBytes(t *testing.T) {
	q, err := bind(time.UTC, "SELECT ?", []byte("A\x00B"))
	assert.NoError(t, err)
	assert.Equal(t, "SELECT 'A\\0B'", q)

	q, err = bind(time.UTC, "SELECT ?", []byte(`a'b\c`))
	assert.NoError(t, err)
	assert.Equal(t, `SELECT 'a\'b\\c'`, q)

	q, err = bind(time.UTC, "SELECT ?", []byte{})
	assert.NoError(t, err)
	assert.Equal(t, "SELECT ''", q)

	q, err = bind(time.UTC, "SELECT ?", []byte(nil))
	assert.NoError(t, err)
	assert.Equal(t, "SELECT NULL", q)

	nilBytes := []byte(nil)
	q, err = bind(time.UTC, "SELECT ?", &nilBytes)
	assert.NoError(t, err)
	assert.Equal(t, "SELECT NULL", q)

	// nested []byte/[]uint8 stay Array(UInt8) — same Go type as String
	// bytes, but map[K][]uint8 and Array(Array(UInt8)) depend on it.
	q, err = bind(time.UTC, "SELECT ?", [][]byte{[]byte("x"), []byte("y")})
	assert.NoError(t, err)
	assert.Equal(t, "SELECT [[120], [121]]", q)

	q, err = bind(time.UTC, "SELECT ?", ArraySet{[]byte("x"), []byte("y")})
	assert.NoError(t, err)
	assert.Equal(t, "SELECT [[120], [121]]", q)

	q, err = bind(time.UTC, "SELECT ?", GroupSet{Value: []any{[]byte("x"), 1}})
	assert.NoError(t, err)
	assert.Equal(t, "SELECT ([120], 1)", q)

	q, err = bind(time.UTC, "SELECT ?", map[uint8][]uint8{1: {2, 3}})
	assert.NoError(t, err)
	assert.Equal(t, "SELECT map(1, [2, 3])", q)
}

func TestFormatDuration(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want string
	}{
		{0, "'00:00:00'"},
		{14*time.Hour + 30*time.Minute, "'14:30:00'"},
		{1*time.Second + 250*time.Millisecond, "'00:00:01.25'"},
		{123 * time.Nanosecond, "'00:00:00.000000123'"},
		{-90 * time.Second, "'-00:01:30'"},
		{25 * time.Hour, "'25:00:00'"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, formatDuration(tc.in), "in=%v", tc.in)
	}
}

// TestBindDuration_Time64Precision covers Time/Time64 with different precision
// (seconds, milli, micro, nano) — the server parses each as the corresponding
// Time64 scale. The binder always emits the minimal fractional form via
// formatDuration, which ClickHouse accepts for any Time64 precision.
func TestBindDuration_Time64Precision(t *testing.T) {
	cases := []struct {
		name string
		dur  time.Duration
		want string
	}{
		// Time (seconds, no fraction)
		{"Time seconds", 8*time.Hour + 15*time.Minute + 30*time.Second, "'08:15:30'"},
		// Time64(3) — milliseconds
		{"Time64(3) milliseconds", 1*time.Second + 123*time.Millisecond, "'00:00:01.123'"},
		{"Time64(3) trimmed", 1*time.Second + 120*time.Millisecond, "'00:00:01.12'"},
		// Time64(6) — microseconds
		{"Time64(6) microseconds", 1*time.Second + 123456*time.Microsecond, "'00:00:01.123456'"},
		{"Time64(6) trimmed", 1*time.Second + 123400*time.Microsecond, "'00:00:01.1234'"},
		// Time64(9) — nanoseconds
		{"Time64(9) nanoseconds", 1*time.Second + 123456789*time.Nanosecond, "'00:00:01.123456789'"},
		{"Time64(9) trimmed", 1*time.Second + 100000000*time.Nanosecond, "'00:00:01.1'"},
		// Negative with fraction (Time64)
		{"negative Time64(3)", -(2*time.Hour + 500*time.Millisecond), "'-02:00:00.5'"},
		// Array(Time) and Array(Time64) via join
		{"zero", 0, "'00:00:00'"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := bind(time.UTC, "SELECT ?", tc.dur)
			assert.NoError(t, err)
			assert.Equal(t, "SELECT "+tc.want, q)
			// formatDuration directly should match the quoted literal
			assert.Equal(t, tc.want, formatDuration(tc.dur))
		})
	}
	// Array(Time64) — durations inside an array keep quoted form
	q, err := bind(time.UTC, "SELECT ?", []time.Duration{1 * time.Second, 2*time.Second + 500*time.Millisecond})
	assert.NoError(t, err)
	assert.Equal(t, "SELECT ['00:00:01', '00:00:02.5']", q)

	// Map with Duration values
	q, err = bind(time.UTC, "SELECT ?", map[string]time.Duration{"a": 1*time.Second + 123*time.Millisecond})
	assert.NoError(t, err)
	assert.Equal(t, "SELECT map('a', '00:00:01.123')", q)
}
