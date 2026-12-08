package issues

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

func TestIssue2217(t *testing.T) {
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, nil, nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		if !clickhouse_tests.CheckMinServerServerVersion(conn, 25, 6, 0) {
			t.Skip("Time requires ClickHouse 25.6 or later")
		}

		ctx := context.Background()
		if !clickhouse_tests.CheckMinServerServerVersion(conn, 25, 12, 0) {
			clickhouse_tests.SkipOnCloud(t)
			ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"enable_time_time64_type": 1}))
		}

		table := fmt.Sprintf("test_issue_2217_%d", time.Now().UnixNano())
		require.NoError(t, conn.Exec(ctx, "CREATE TABLE "+table+" (v Time) ENGINE = MergeTree ORDER BY tuple()"))
		t.Cleanup(func() { require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table)) })

		batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table)
		require.NoError(t, err)
		defer batch.Close()
		require.NoError(t, batch.Append(5*time.Second))
		require.ErrorContains(t, batch.Append(4294967301*time.Second), "overflows Time")
		require.ErrorIs(t, batch.Send(), clickhouse.ErrBatchInvalid)

		var rows uint64
		require.NoError(t, conn.QueryRow(ctx, "SELECT count() FROM "+table).Scan(&rows))
		require.Zero(t, rows)
	})
}
