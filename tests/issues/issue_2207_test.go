package issues

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// https://github.com/ClickHouse/clickhouse-go/issues/2207
func Test2207(t *testing.T) {
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, nil, nil, nil)
		require.NoError(t, err)
		clickhouse_tests.CleanupNativeConn(t, conn)
		if !clickhouse_tests.CheckMinServerServerVersion(t, conn, 26, 11, 0) {
			t.Skip("requires JSON SHARED typed paths")
		}

		ctx := t.Context()
		require.NoError(t, conn.Exec(ctx, "CREATE TABLE issue_2207 (j JSON(SHARED a UInt64, b String)) ENGINE = MergeTree ORDER BY tuple()"))
		defer func() { require.NoError(t, conn.Exec(ctx, "DROP TABLE issue_2207")) }()
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO issue_2207 (j)")
		require.NoError(t, err)
		row := clickhouse.NewJSON()
		row.SetValueAtPath("a", uint64(7))
		row.SetValueAtPath("b", "x")
		require.NoError(t, batch.Append(row))
		require.NoError(t, batch.Send())

		var got clickhouse.JSON
		require.NoError(t, conn.QueryRow(ctx, "SELECT j FROM issue_2207").Scan(&got))
		require.Equal(t, row.ValuesByPath(), got.ValuesByPath())
	})
}
