package issues

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/tests"
	"github.com/ClickHouse/clickhouse-go/v2/tests/std"
)

func TestIssue2288(t *testing.T) {
	const query = "SELECT {v:String}"
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)
	tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		opts := tests.ClientOptionsFromEnv(env, nil, protocol == clickhouse.HTTP)
		t.Run("native", func(t *testing.T) {
			conn, err := clickhouse.Open(&opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			if !tests.CheckMinServerServerVersion(conn, 22, 8, 0) {
				t.Skip("server-side query parameters require ClickHouse 22.8+")
			}
			row := conn.QueryRow(t.Context(), query, clickhouse.Named("v", strings.NewReader("ab")))
			require.ErrorIs(t, row.Err(), clickhouse.ErrUnsupportedQueryParameter)
		})
		t.Run("database/sql", func(t *testing.T) {
			db := clickhouse.OpenDB(&opts)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			if !std.CheckMinServerVersion(db, 22, 8, 0) {
				t.Skip("server-side query parameters require ClickHouse 22.8+")
			}
			row := db.QueryRowContext(t.Context(), query, sql.Named("v", strings.NewReader("ab")))
			require.ErrorIs(t, row.Err(), clickhouse.ErrUnsupportedQueryParameter)
		})
	})
}
