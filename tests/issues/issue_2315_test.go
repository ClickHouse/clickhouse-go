package issues

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

type issue2315Row interface {
	Scan(...any) error
}

// "j.@a" reads the JSON subobject a of j; with named arguments the client must
// send it as it is and bind only "@a" (the placeholder of the same name).
func test2315(t *testing.T, queryRow func(context.Context, string, ...any) issue2315Row, arg any) {
	t.Helper()
	var sub, value string
	require.NoError(t, queryRow(context.Background(),
		`SELECT toString(j.@a), toString(@a) FROM (SELECT CAST('{"a":{"b":1},"c":2}' AS JSON) AS j)`, arg,
	).Scan(&sub, &value))
	require.Equal(t, `{"b":1}`, sub)
	require.Equal(t, "c", value)
}

func Test2315(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)
	settings := clickhouse_tests.TestClientDefaultSettings(testEnv)
	settings["allow_experimental_json_type"] = true
	// `toString(JSON)` quotes 64-bit integers by default on ClickHouse < 25.4
	// and emits them unquoted on newer servers. Pin the setting so the
	// assertion on {"b":1} doesn't depend on the server version.
	settings["output_format_json_quote_64bit_integers"] = false
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection("issues", t, protocol, settings, nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		if !clickhouse_tests.CheckMinServerServerVersion(conn, 24, 8, 0) {
			t.Skip("unsupported clickhouse version for JSON type")
		}
		// The JSON type came in 24.8, but "j.@path" came later and not in every
		// version the tests run against, so ask the server first (no arguments,
		// so nothing is bound).
		var probe string
		if err := conn.QueryRow(context.Background(),
			`SELECT toString(j.@a) FROM (SELECT CAST('{"a":{"b":1}}' AS JSON) AS j)`,
		).Scan(&probe); err != nil {
			t.Skipf("server does not read j.@path: %v", err)
		}
		t.Run("clickhouse", func(t *testing.T) {
			test2315(t, func(ctx context.Context, query string, args ...any) issue2315Row {
				return conn.QueryRow(ctx, query, args...)
			}, clickhouse.Named("a", "c"))
		})
		t.Run("database_sql", func(t *testing.T) {
			opts := clickhouse_tests.ClientOptionsFromEnv(testEnv, settings, protocol == clickhouse.HTTP)
			db, err := sql.Open("clickhouse", clickhouse_tests.OptionsToDSN(&opts))
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() })
			test2315(t, func(ctx context.Context, query string, args ...any) issue2315Row {
				return db.QueryRowContext(ctx, query, args...)
			}, sql.Named("a", "c"))
		})
	})
}
