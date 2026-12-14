package issues

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// The inline data after FORMAT <name> of an INSERT is stored as written: the
// client binds placeholders only in the statement before it.
func Test2299(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)
	settings := clickhouse_tests.TestClientDefaultSettings(testEnv)
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		ctx := context.Background()
		conn, err := clickhouse_tests.GetConnection("issues", t, protocol, settings, nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		require.NoError(t, conn.Exec(ctx, "CREATE OR REPLACE TABLE issue_2299 (k String, s String) ENGINE = MergeTree ORDER BY tuple()"))
		t.Cleanup(func() { _ = conn.Exec(ctx, "DROP TABLE IF EXISTS issue_2299") })

		const ins = "INSERT INTO issue_2299 SETTINGS insert_deduplication_token = "
		require.NoError(t, conn.Exec(ctx, ins+"@t FORMAT TSV\nnamed\tbob@t.example\n", clickhouse.Named("t", "tok1")))
		require.NoError(t, conn.Exec(ctx, ins+"@t FORMAT TSV\nunbound\tbob@example.com\n", clickhouse.Named("t", "tok2")))
		require.NoError(t, conn.Exec(ctx, ins+"$1 FORMAT TSV\nnumeric\tprice $1\n", "tok3"))
		require.NoError(t, conn.Exec(ctx, ins+"? FORMAT TSV\npositional\twhat?\n", "tok4"))
		require.NoError(t, conn.Exec(ctx, ins+"@t FORMAT TSV\nbraces\tx{a:String}\n", clickhouse.Named("t", "tok5")))

		opts := clickhouse_tests.ClientOptionsFromEnv(testEnv, settings, protocol == clickhouse.HTTP)
		db, err := sql.Open("clickhouse", clickhouse_tests.OptionsToDSN(&opts))
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })
		_, err = db.ExecContext(ctx, ins+"@t FORMAT TSV\nsql\tbob@t.example\n", sql.Named("t", "tok6"))
		require.NoError(t, err)

		rows, err := conn.Query(ctx, "SELECT k, s FROM issue_2299 ORDER BY k")
		require.NoError(t, err)
		got := map[string]string{}
		for rows.Next() {
			var k, s string
			require.NoError(t, rows.Scan(&k, &s))
			got[k] = s
		}
		require.NoError(t, rows.Err())
		require.Equal(t, map[string]string{
			"braces":     "x{a:String}",
			"named":      "bob@t.example",
			"numeric":    "price $1",
			"positional": "what?",
			"sql":        "bob@t.example",
			"unbound":    "bob@example.com",
		}, got)
	})
}
