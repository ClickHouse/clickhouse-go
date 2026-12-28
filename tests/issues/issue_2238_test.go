package issues

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

func Test2238DateTime64ExternalTable(t *testing.T) {
	testEnv, err := GetIssuesTestEnvironment()
	require.NoError(t, err)

	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })

		table, err := ext.NewTable("external_datetimes", ext.Column("value", "DateTime64"))
		require.NoError(t, err)
		want := time.Date(2026, 1, 2, 3, 4, 5, 79_000_000, time.UTC)
		require.NoError(t, table.Append(want))

		ctx := clickhouse.Context(context.Background(), clickhouse.WithExternalTable(table))
		var got int64
		require.NoError(t, conn.QueryRow(ctx, "SELECT toUnixTimestamp64Milli(value) FROM external_datetimes").Scan(&got))
		require.Equal(t, want.UnixMilli(), got)
	})
}
