package issues

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2416 verifies that when Flush fails during resetConnection because the server
// rejects the INSERT (e.g. max_concurrent_queries_for_user), the acquired connection is
// released, the batch remains marked released with its buffered rows intact, and a
// subsequent Flush retries resetConnection and writes all rows.
// See https://github.com/ClickHouse/clickhouse-go/issues/2416.
func Test2416(t *testing.T) {
	clickhouse_tests.SkipOnCloud(t, "max_concurrent_queries_for_user is constrained and per-replica on ClickHouse Cloud")

	env, err := clickhouse_tests.GetTestEnvironment(testSet)
	require.NoError(t, err)

	opts := clickhouse_tests.ClientOptionsFromEnv(env, clickhouse_tests.TestClientDefaultSettings(env), false)
	opts.MaxOpenConns = 2
	opts.MaxIdleConns = 2

	conn, err := clickhouse.Open(&opts)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })

	ctx := context.Background()

	busyFlush := func(t *testing.T, batch driver.Batch) error {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			done <- conn.Exec(ctx, "SELECT sleep(1.5)")
		}()
		time.Sleep(400 * time.Millisecond)
		flushErr := batch.Flush()
		require.NoError(t, <-done)
		return flushErr
	}

	t.Run("WithReleaseConnection", func(t *testing.T) {
		tableName := fmt.Sprintf("test_2416_release_%s", clickhouse_tests.RandAsciiString(6))
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (n UInt64) ENGINE = MergeTree ORDER BY n", tableName)))
		t.Cleanup(func() {
			if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
				t.Logf("DROP TABLE %s failed: %v", tableName, err)
			}
		})

		insertCtx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
			"max_concurrent_queries_for_user": 1,
		}))
		batch, err := conn.PrepareBatch(insertCtx, fmt.Sprintf("INSERT INTO %s", tableName), driver.WithReleaseConnection())
		require.NoError(t, err)
		t.Cleanup(func() { _ = batch.Close() })

		require.NoError(t, batch.Append(uint64(1)))

		// First Flush is rejected by the server while the other query runs.
		require.Error(t, busyFlush(t, batch))
		assert.Equal(t, 1, batch.Rows())

		// Once the other query completes, retrying Flush must open a new INSERT and send row 1.
		require.NoError(t, batch.Flush())
		assert.Equal(t, 0, batch.Rows())

		require.NoError(t, batch.Append(uint64(2)))
		require.NoError(t, batch.Send())

		var got []uint64
		require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT arraySort(groupArray(n)) FROM %s", tableName)).Scan(&got))
		assert.Equal(t, []uint64{1, 2}, got)
	})

	t.Run("WithReleaseConnection and WithCloseOnFlush", func(t *testing.T) {
		tableName := fmt.Sprintf("test_2416_release_close_%s", clickhouse_tests.RandAsciiString(6))
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (n UInt64) ENGINE = MergeTree ORDER BY n", tableName)))
		t.Cleanup(func() {
			if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
				t.Logf("DROP TABLE %s failed: %v", tableName, err)
			}
		})

		insertCtx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
			"max_concurrent_queries_for_user": 1,
		}))
		batch, err := conn.PrepareBatch(
			insertCtx,
			fmt.Sprintf("INSERT INTO %s", tableName),
			driver.WithReleaseConnection(),
			driver.WithCloseOnFlush(),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = batch.Close() })

		require.NoError(t, batch.Append(uint64(1)))

		require.Error(t, busyFlush(t, batch))
		assert.Equal(t, 1, batch.Rows())

		require.NoError(t, batch.Flush())
		assert.Equal(t, 0, batch.Rows())

		require.NoError(t, batch.Append(uint64(2)))
		require.NoError(t, batch.Send())

		var got []uint64
		require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT arraySort(groupArray(n)) FROM %s", tableName)).Scan(&got))
		assert.Equal(t, []uint64{1, 2}, got)
	})

	t.Run("WithCloseOnFlush only", func(t *testing.T) {
		tableName := fmt.Sprintf("test_2416_close_%s", clickhouse_tests.RandAsciiString(6))
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (n UInt64) ENGINE = MergeTree ORDER BY n", tableName)))
		t.Cleanup(func() {
			if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
				t.Logf("DROP TABLE %s failed: %v", tableName, err)
			}
		})

		insertCtx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
			"max_concurrent_queries_for_user": 1,
		}))
		batch, err := conn.PrepareBatch(insertCtx, fmt.Sprintf("INSERT INTO %s", tableName), driver.WithCloseOnFlush())
		require.NoError(t, err)
		t.Cleanup(func() { _ = batch.Close() })

		require.NoError(t, batch.Append(uint64(1)))
		require.NoError(t, batch.Flush())

		require.NoError(t, batch.Append(uint64(2)))
		require.Error(t, busyFlush(t, batch))
		assert.Equal(t, 1, batch.Rows())

		require.NoError(t, batch.Flush())
		assert.Equal(t, 0, batch.Rows())

		require.NoError(t, batch.Send())

		var got []uint64
		require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT arraySort(groupArray(n)) FROM %s", tableName)).Scan(&got))
		assert.Equal(t, []uint64{1, 2}, got)
	})
}
