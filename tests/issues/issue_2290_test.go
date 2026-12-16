package issues

import (
	"strings"
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// https://github.com/ClickHouse/clickhouse-go/issues/2290
func Test2290(t *testing.T) {
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, nil, nil, nil)
		require.NoError(t, err)
		clickhouse_tests.CleanupNativeConn(t, conn)
		if !clickhouse_tests.CheckMinServerServerVersion(t, conn, 26, 12, 0) {
			t.Skip("requires Decimal512")
		}
		ctx := t.Context()
		require.NoError(t, conn.Exec(ctx, "CREATE TABLE issue_2290 (id UInt8, d Decimal(80, 2)) ENGINE = MergeTree ORDER BY id"))
		defer func() { require.NoError(t, conn.Exec(ctx, "DROP TABLE issue_2290")) }()
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO issue_2290 (id, d)")
		require.NoError(t, err)
		values := []string{"1.23", "-2.34", strings.Repeat("9", 78) + ".99"}
		for i, v := range values {
			require.NoError(t, batch.Append(uint8(i), decimal.RequireFromString(v)))
		}
		require.NoError(t, batch.Send())

		rows, err := conn.Query(ctx, "SELECT d, toString(d) FROM issue_2290 ORDER BY id")
		require.NoError(t, err)
		defer rows.Close()
		for _, want := range values {
			require.True(t, rows.Next())
			var got decimal.Decimal
			var serverValue string
			require.NoError(t, rows.Scan(&got, &serverValue))
			require.Equal(t, want, serverValue)
			require.Equal(t, want, got.String())
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	})
}
