package issues

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

type issue2314Row interface {
	Scan(...any) error
}

// "@@version" reads a server global variable; with named arguments the client
// must send it as it is and bind only "@p".
func test2314(t *testing.T, queryRow func(context.Context, string, ...any) issue2314Row, arg any) {
	t.Helper()
	var (
		version string
		value   int64
	)
	require.NoError(t, queryRow(context.Background(), "SELECT @@version, toInt64(@p)", arg).Scan(&version, &value))
	require.NotEmpty(t, version)
	require.Equal(t, int64(5), value)
}

func Test2314(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		t.Run("clickhouse", func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection("issues", t, protocol, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			test2314(t, func(ctx context.Context, query string, args ...any) issue2314Row {
				return conn.QueryRow(ctx, query, args...)
			}, clickhouse.Named("p", 5))
		})
		t.Run("database_sql", func(t *testing.T) {
			opts := clickhouse_tests.ClientOptionsFromEnv(testEnv, nil, protocol == clickhouse.HTTP)
			db, err := sql.Open("clickhouse", clickhouse_tests.OptionsToDSN(&opts))
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() })
			test2314(t, func(ctx context.Context, query string, args ...any) issue2314Row {
				return db.QueryRowContext(ctx, query, args...)
			}, sql.Named("p", 5))
		})
	})
}
