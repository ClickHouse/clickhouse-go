package std

import (
	"context"
	"crypto/tls"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

func TestStdBindUnicodeQuotes(t *testing.T) {
	useSSL, err := strconv.ParseBool(clickhouse_tests.GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)
	var tlsConfig *tls.Config
	if useSSL {
		tlsConfig = &tls.Config{}
	}

	cases := []struct {
		name  string
		query string
		args  []any
		want  string
	}{
		{"single_positional", "SELECT ‘a?b’, toInt64(?)", []any{7}, "a?b"},
		{"single_numeric", "SELECT ‘$1’, toInt64($1)", []any{7}, "$1"},
		{"single_named", "SELECT ‘@n’, toInt64(@n)", []any{clickhouse.Named("n", 7)}, "@n"},
		{"single_mixed_false_positive", "SELECT ‘?’, toInt64($1)", []any{7}, "?"},
		{"single_escaped_question", `SELECT ‘a\?b’, toInt64(?)`, []any{7}, `a\?b`},
		{"single_backslash_before_close", `SELECT ‘a\’, toInt64(?)`, []any{7}, `a\`},
		{"single_query_param_syntax", "SELECT ‘{a:String}’, toInt64(?)", []any{7}, "{a:String}"},
		{"double_positional", "SELECT “col?name”, toInt64(?) FROM (SELECT 'item' AS `col?name`)", []any{7}, "item"},
		{"double_numeric", "SELECT “col$1”, toInt64($1) FROM (SELECT 'item' AS `col$1`)", []any{7}, "item"},
		{"double_named", "SELECT “col@n”, toInt64(@n) FROM (SELECT 'item' AS `col@n`)", []any{clickhouse.Named("n", 7)}, "item"},
		{"double_mixed_false_positive", "SELECT “col$1”, toInt64(?) FROM (SELECT 'item' AS `col$1`)", []any{7}, "item"},
		{"double_escaped_question", "SELECT “col\\?name”, toInt64(?) FROM (SELECT 'item' AS `col\\?name`)", []any{7}, "item"},
		{"double_query_param_syntax", "SELECT “{a:String}”, toInt64(?) FROM (SELECT 'item' AS `{a:String}`)", []any{7}, "item"},
	}

	ctx := context.Background()

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(protocol.String(), func(t *testing.T) {
			conn, err := GetStdOpenDBConnection(protocol, nil, tlsConfig, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			if !CheckMinServerVersion(t, conn, 24, 5, 0) {
				t.Skip("unicode quotes require ClickHouse 24.5+")
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					var text string
					var num int64
					require.NoError(t, conn.QueryRowContext(ctx, tc.query, tc.args...).Scan(&text, &num))
					require.Equal(t, tc.want, text)
					require.Equal(t, int64(7), num)
				})
			}

			t.Run("ascii_quote_inside_unicode_quotes", func(t *testing.T) {
				var first, second string
				var num int64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT ‘it's’, 'what?', toInt64(?)", 7).Scan(&first, &second, &num))
				require.Equal(t, "it's", first)
				require.Equal(t, "what?", second)
				require.Equal(t, int64(7), num)

				require.NoError(t, conn.QueryRowContext(ctx, "SELECT “it's”, 'what?', toInt64(?) FROM (SELECT 'item' AS “it's”)", 7).Scan(&first, &second, &num))
				require.Equal(t, "item", first)
				require.Equal(t, "what?", second)
				require.Equal(t, int64(7), num)
			})
		})
	}
}
