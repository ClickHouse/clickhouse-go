package issues

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
	clickhouse_std_tests "github.com/ClickHouse/clickhouse-go/v2/tests/std"
)

// https://github.com/ClickHouse/clickhouse-go/issues/2429
func Test2429(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment(testSet)
	require.NoError(t, err)

	for _, compression := range []clickhouse.CompressionMethod{clickhouse.CompressionNone, clickhouse.CompressionLZ4} {
		t.Run(compression.String(), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection(testSet, t, clickhouse.Native, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, &clickhouse.Compression{Method: compression})
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			ctx := clickhouse.Context(context.Background(), clickhouse.WithSettings(clickhouse.Settings{"extremes": 1}))
			rows, err := conn.Query(ctx, "SELECT number FROM numbers(3)")
			require.NoError(t, err)
			var got []uint64
			for rows.Next() {
				var n uint64
				require.NoError(t, rows.Scan(&n))
				got = append(got, n)
			}
			require.NoError(t, rows.Close())
			require.NoError(t, rows.Err())
			require.Equal(t, []uint64{0, 1, 2}, got)

			var result []struct {
				Number uint64 `ch:"number"`
			}
			require.NoError(t, conn.Select(ctx, &result, "SELECT number FROM numbers(3)"))
			require.Len(t, result, 3)
		})
	}

	t.Run("database/sql", func(t *testing.T) {
		db, err := clickhouse_std_tests.GetOpenDBConnection(testSet, clickhouse.Native, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })

		ctx := clickhouse.Context(context.Background(), clickhouse.WithSettings(clickhouse.Settings{"extremes": 1}))
		rows, err := db.QueryContext(ctx, "SELECT number FROM numbers(3)")
		require.NoError(t, err)
		t.Cleanup(func() { rows.Close() })
		var got []uint64
		for rows.Next() {
			var n uint64
			require.NoError(t, rows.Scan(&n))
			got = append(got, n)
		}
		require.NoError(t, rows.Err())
		require.Equal(t, []uint64{0, 1, 2}, got)
	})
}
