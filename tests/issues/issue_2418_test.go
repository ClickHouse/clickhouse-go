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

// Test2418 verifies that after Flush fails to acquire a connection on a batch opened
// with WithReleaseConnection, a subsequent AppendStruct does not panic and all rows
// are written once a connection becomes available again.
// See https://github.com/ClickHouse/clickhouse-go/issues/2418.
func Test2418(t *testing.T) {
	type row struct {
		N uint64 `ch:"n"`
	}

	env, err := clickhouse_tests.GetTestEnvironment(testSet)
	require.NoError(t, err)

	opts := clickhouse_tests.ClientOptionsFromEnv(env, clickhouse_tests.TestClientDefaultSettings(env), false)
	opts.MaxOpenConns = 1
	opts.MaxIdleConns = 1
	opts.DialTimeout = 300 * time.Millisecond

	conn, err := clickhouse.Open(&opts)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })

	ctx := context.Background()
	tableName := fmt.Sprintf("test_2418_%s", clickhouse_tests.RandAsciiString(6))
	require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (n UInt64) ENGINE = MergeTree ORDER BY n", tableName)))
	t.Cleanup(func() {
		if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
			t.Logf("DROP TABLE %s failed: %v", tableName, err)
		}
	})

	batch, err := conn.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s", tableName), driver.WithReleaseConnection())
	require.NoError(t, err)
	t.Cleanup(func() { _ = batch.Close() })
	require.NoError(t, batch.AppendStruct(&row{N: 1}))

	// Hold the single connection in the pool with an open batch so Flush fails to acquire one.
	holder, err := conn.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s", tableName))
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Close() })

	err = batch.Flush()
	require.ErrorIs(t, err, clickhouse.ErrAcquireConnTimeout)
	assert.Equal(t, 1, batch.Rows())

	// AppendStruct must not panic while b.conn could not be acquired.
	require.NoError(t, batch.AppendStruct(&row{N: 2}))
	assert.Equal(t, 2, batch.Rows())

	// Release the held connection back to the pool and flush + send both buffered rows.
	require.NoError(t, holder.Close())
	require.NoError(t, batch.Flush())
	require.NoError(t, batch.Send())

	var got []uint64
	require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT arraySort(groupArray(n)) FROM %s", tableName)).Scan(&got))
	assert.Equal(t, []uint64{1, 2}, got)
}
